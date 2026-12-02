use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::codec::schema::{
    encode_with_schema, parse_avro_with_references, parse_confluent_wire_format, parse_definition,
    DecodeError, DecodedPayload, SchemaDefinition,
};
use crate::error::{KafkaError, KafkaResult};
use crate::model::schema::{SchemaRef, SchemaReference};

/// Asynchronous Schema Registry REST API client with thread-safe memory caching.
#[derive(Clone)]
pub struct SchemaRegistryClient {
    base_url: String,
    cache: Arc<RwLock<HashMap<u32, SchemaDefinition>>>,
    native_cache: Arc<RwLock<HashMap<DecodeId, SchemaDefinition>>>,
    /// Per-request limit; `None` keeps the HTTP client's default (30 s).
    timeout: Option<std::time::Duration>,
}

impl SchemaRegistryClient {
    /// Creates a new Schema Registry client pointing to specified base URL (e.g. "http://localhost:8081").
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            cache: Arc::new(RwLock::new(HashMap::new())),
            native_cache: Arc::new(RwLock::new(HashMap::new())),
            timeout: None,
        }
    }

    /// Sets the time each request may take (see
    /// [`crate::kafka::http::Endpoint::with_timeout`]).
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Pre-populates the schema cache with a known schema definition.
    pub fn with_cached_schema(self, def: SchemaDefinition) -> Self {
        let mut map = HashMap::new();
        map.insert(def.id, def);
        Self {
            base_url: self.base_url,
            cache: Arc::new(RwLock::new(map)),
            native_cache: self.native_cache,
            timeout: self.timeout,
        }
    }

    /// Returns base URL of this Schema Registry client.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Fetches schema definition by its global ID, checking memory cache first.
    pub async fn get_schema_by_id(&self, id: u32) -> KafkaResult<SchemaDefinition> {
        match self.lookup_schema_by_id(id).await? {
            IdLookup::Found(def) => Ok(def),
            IdLookup::NotFound(e) => Err(e),
        }
    }

    /// [`Self::get_schema_by_id`], telling apart the registry answering that
    /// it has no schema with this id (`IdLookup::NotFound`) from a lookup
    /// that failed otherwise (`Err`).
    async fn lookup_schema_by_id(&self, id: u32) -> KafkaResult<IdLookup> {
        // 1. Check local cache
        {
            let cache = self.cache.read().await;
            if let Some(def) = cache.get(&id) {
                return Ok(IdLookup::Found(def.clone()));
            }
        }

        // 2. Fetch over HTTP
        let path = format!("/schemas/ids/{}", id);
        let response = self.http_response("GET", &path, None).await?;
        if !response.is_success() {
            let error = registry_error(&response);
            return if is_schema_not_found(&response) {
                Ok(IdLookup::NotFound(error))
            } else {
                Err(error)
            };
        }
        let body = response.body;

        let mut def = parse_definition(&body, false).map_err(|e| {
            KafkaError::schema(format!("Schema Registry response for ID {id}: {e}"))
        })?;
        def.id = id;
        self.resolve_references(&mut def).await?;

        // 3. Save to cache
        {
            let mut cache = self.cache.write().await;
            cache.insert(id, def.clone());
        }

        Ok(IdLookup::Found(def))
    }

    /// Looks up a schema by an id read from a record: Confluent ids through
    /// the (compatibility) API at the base URL, Apicurio global and content
    /// ids through Apicurio's native API.
    async fn lookup_decode_id(&self, id: DecodeId) -> KafkaResult<IdLookup> {
        let (kind, parameter, number) = match id {
            DecodeId::Confluent(id) => return self.lookup_schema_by_id(id).await,
            DecodeId::Global(n) => ("globalIds", "globalId", n),
            DecodeId::Content(n) => ("contentIds", "contentId", n),
        };
        if let Some(def) = self.native_cache.read().await.get(&id) {
            return Ok(IdLookup::Found(def.clone()));
        }
        let mut last_error = None;
        for api in native_api_urls(&self.base_url) {
            let path = format!("/ids/{kind}/{number}?returnArtifactType=true");
            let response = self.http_response_at(&api, "GET", &path, None).await?;
            if !response.is_success() {
                let error = registry_error(&response);
                if is_native_not_found(&response) {
                    return Ok(IdLookup::NotFound(error));
                }
                // A plain 404 is an API version this registry does not
                // serve (Apicurio 2.x has no v3 API); try the next one.
                let next = response.status == 404;
                last_error = Some(error);
                if next {
                    continue;
                }
                break;
            }
            let header_type = response
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("x-registry-artifacttype"))
                .map(|(_, value)| value.trim().to_string())
                .filter(|value| !value.is_empty());
            let schema_type = match header_type {
                Some(kind) => kind,
                None => {
                    let search = format!("/search/artifacts?{parameter}={number}&limit=1");
                    let metadata = self.http_response_at(&api, "GET", &search, None).await?;
                    if !metadata.is_success() {
                        return Err(registry_error(&metadata));
                    }
                    artifact_type_from_search(&metadata.body)?
                }
            };
            let body =
                serde_json::json!({"schema": response.body, "schemaType": schema_type}).to_string();
            let def = parse_definition(&body, false).map_err(|e| {
                KafkaError::schema(format!("Apicurio Registry response for {id}: {e}"))
            })?;
            self.native_cache.write().await.insert(id, def.clone());
            return Ok(IdLookup::Found(def));
        }
        Err(last_error
            .unwrap_or_else(|| KafkaError::schema("Apicurio Registry native API unavailable")))
    }

    /// Fills `resolved_references` with the text of every schema `def`
    /// references, directly or through other references.
    async fn resolve_references(&self, def: &mut SchemaDefinition) -> KafkaResult<()> {
        let mut pending = def.references.clone();
        let mut seen = std::collections::HashSet::new();
        let mut texts = Vec::new();
        let mut names = Vec::new();
        while let Some(r) = pending.pop() {
            if !seen.insert((r.subject.clone(), r.version)) {
                continue;
            }
            if seen.len() > 64 {
                return Err(KafkaError::schema("Too many schema references"));
            }
            let path = if r.version < 0 {
                format!("/subjects/{}/versions/latest", path_segment(&r.subject))
            } else {
                format!(
                    "/subjects/{}/versions/{}",
                    path_segment(&r.subject),
                    r.version
                )
            };
            // A reference that cannot be read leaves its types unresolved
            // (shown by field number) instead of failing the whole schema.
            let referenced = match self.http_get(&path).await {
                Ok(body) => serde_json::from_str::<SchemaDefinition>(&body).ok(),
                Err(e) => {
                    tracing::debug!(subject = r.subject, %e, "Schema reference unavailable");
                    None
                }
            };
            if let Some(referenced) = referenced {
                pending.extend(referenced.references);
                texts.push(referenced.schema);
                names.push(r.name);
            }
        }
        def.resolved_references = texts;
        def.resolved_reference_names = names;
        Ok(())
    }

    /// Fetches all registered subject names in Schema Registry.
    pub async fn list_subjects(&self) -> KafkaResult<Vec<String>> {
        let body = self.http_get("/subjects").await?;
        let subjects: Vec<String> = serde_json::from_str(&body).map_err(|e| {
            KafkaError::schema(format!(
                "Failed to parse subjects list from Schema Registry: {}",
                e
            ))
        })?;
        Ok(subjects)
    }

    /// Fetches latest schema version for a specific subject.
    pub async fn get_latest_subject_schema(&self, subject: &str) -> KafkaResult<SchemaDefinition> {
        let path = format!("/subjects/{}/versions/latest", path_segment(subject));
        let body = self.http_get(&path).await?;
        let mut def = parse_definition(&body, true).map_err(|e| {
            KafkaError::schema(format!("Latest schema for subject '{subject}': {e}"))
        })?;
        self.resolve_references(&mut def).await?;

        // Cache by ID if available
        if def.id > 0 {
            let mut cache = self.cache.write().await;
            cache.insert(def.id, def.clone());
        }

        Ok(def)
    }

    /// Performs an asynchronous lightweight HTTP/1.1 GET request over Tokio TCP.
    /// The compatibility level that applies to `subject`: its own, else the
    /// registry-wide default.
    pub async fn compatibility(&self, subject: &str) -> KafkaResult<String> {
        let level = |body: &str| {
            serde_json::from_str::<serde_json::Value>(body)
                .ok()
                .and_then(|v| {
                    v.get("compatibilityLevel")
                        .or_else(|| v.get("compatibility"))
                        .and_then(|l| l.as_str())
                        .map(str::to_string)
                })
                .ok_or_else(|| KafkaError::schema("Unexpected compatibility response"))
        };
        match self
            .http_get(&format!("/config/{}", path_segment(subject)))
            .await
        {
            Ok(body) => level(&body),
            Err(_) => level(&self.http_get("/config").await?),
        }
    }

    /// Sets `subject`'s compatibility level (BACKWARD, FORWARD, FULL, NONE, ...).
    pub async fn set_compatibility(&self, subject: &str, level: &str) -> KafkaResult<()> {
        let body = serde_json::json!({ "compatibility": level }).to_string();
        self.http(
            "PUT",
            &format!("/config/{}", path_segment(subject)),
            Some(&body),
        )
        .await
        .map(|_| ())
    }

    /// Whether `schema` is compatible with every registered version of
    /// `subject` under its compatibility level, as registering checks a
    /// `*_TRANSITIVE` level (`POST /compatibility/subjects/{s}/versions`).
    pub async fn is_compatible_with_all_versions(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
    ) -> KafkaResult<bool> {
        self.check_compatibility(subject, schema, schema_type, &[], true)
            .await
    }

    /// Whether `schema` could be registered under `subject` (checked against
    /// the latest version with the subject's compatibility level).
    pub async fn is_compatible(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
    ) -> KafkaResult<bool> {
        self.check_compatibility(subject, schema, schema_type, &[], false)
            .await
    }

    /// Asks the registry whether `schema` with its `references` could be
    /// registered under `subject`: against every version when
    /// `all_versions` (`POST /compatibility/subjects/{s}/versions`, as
    /// registering checks a `*_TRANSITIVE` level), else against the latest
    /// (`.../versions/latest`). References should name numbered versions
    /// (see [`Self::resolve_reference_versions`]).
    pub async fn check_compatibility(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
        references: &[SchemaReference],
        all_versions: bool,
    ) -> KafkaResult<bool> {
        self.compatibility_request(
            subject,
            schema,
            schema_type,
            references,
            all_versions,
            false,
        )
        .await
        .map(|(compatible, _)| compatible)
    }

    /// Like [`Self::check_compatibility`], and asks the registry to explain an
    /// incompatibility (`?verbose=true`). The messages are empty when the
    /// schema is compatible or the registry gives none (registries that do
    /// not know the parameter ignore it).
    pub async fn check_compatibility_verbose(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
        references: &[SchemaReference],
        all_versions: bool,
    ) -> KafkaResult<(bool, Vec<String>)> {
        self.compatibility_request(subject, schema, schema_type, references, all_versions, true)
            .await
    }

    async fn compatibility_request(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
        references: &[SchemaReference],
        all_versions: bool,
        verbose: bool,
    ) -> KafkaResult<(bool, Vec<String>)> {
        let body = schema_body(schema, schema_type, references);
        let path = if all_versions {
            format!("/compatibility/subjects/{}/versions", path_segment(subject))
        } else {
            format!(
                "/compatibility/subjects/{}/versions/latest",
                path_segment(subject)
            )
        };
        let path = if verbose {
            format!("{path}?verbose=true")
        } else {
            path
        };
        let response = self.http("POST", &path, Some(&body)).await?;
        let value = serde_json::from_str::<serde_json::Value>(&response).ok();
        let compatible = value
            .as_ref()
            .and_then(|v| v.get("is_compatible").and_then(|b| b.as_bool()))
            .ok_or_else(|| KafkaError::schema("Unexpected compatibility check response"))?;
        let messages = value
            .as_ref()
            .and_then(|v| v.get("messages").and_then(|m| m.as_array()))
            .map(|m| {
                m.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        Ok((compatible, messages))
    }

    /// Replaces every `latest` version (`-1`) in `references` with the
    /// referenced subject's current latest version number, so what is sent
    /// names a fixed version. Fails when a referenced subject is missing.
    pub async fn resolve_reference_versions(
        &self,
        references: &mut [SchemaReference],
    ) -> KafkaResult<()> {
        for reference in references.iter_mut().filter(|r| r.is_latest()) {
            let path = format!(
                "/subjects/{}/versions/latest",
                path_segment(&reference.subject)
            );
            let body = self.http_get(&path).await.map_err(|e| {
                KafkaError::schema(format!(
                    "Reference '{}': cannot read the latest version of '{}': {e}",
                    reference.name, reference.subject
                ))
            })?;
            reference.version = latest_version_number(&body).ok_or_else(|| {
                KafkaError::schema(format!(
                    "Reference '{}': the registry gave no version for '{}'",
                    reference.name, reference.subject
                ))
            })?;
        }
        Ok(())
    }

    /// Registers `schema` as a new version of `subject`; returns its id.
    pub async fn register(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
    ) -> KafkaResult<u32> {
        self.register_with_references(subject, schema, schema_type, &[])
            .await
    }

    /// Registers `schema` with its `references` (numbered versions; see
    /// [`Self::resolve_reference_versions`]) as a new version of
    /// `subject`; returns its id.
    pub async fn register_with_references(
        &self,
        subject: &str,
        schema: &str,
        schema_type: &str,
        references: &[SchemaReference],
    ) -> KafkaResult<u32> {
        let body = schema_body(schema, schema_type, references);
        let response = self
            .http(
                "POST",
                &format!("/subjects/{}/versions", path_segment(subject)),
                Some(&body),
            )
            .await?;
        serde_json::from_str::<serde_json::Value>(&response)
            .ok()
            .and_then(|v| v.get("id").and_then(|id| id.as_u64()))
            .map(|id| id as u32)
            .ok_or_else(|| KafkaError::schema("Unexpected register response"))
    }

    /// Soft-deletes `subject` (all versions); returns the deleted versions.
    pub async fn delete_subject(&self, subject: &str) -> KafkaResult<Vec<u32>> {
        let response = self
            .http(
                "DELETE",
                &format!("/subjects/{}", path_segment(subject)),
                None,
            )
            .await?;
        Ok(serde_json::from_str(&response).unwrap_or_default())
    }

    /// Registered versions of `subject`, oldest first.
    pub async fn list_versions(&self, subject: &str) -> KafkaResult<Vec<u32>> {
        let body = self
            .http_get(&format!("/subjects/{}/versions", path_segment(subject)))
            .await?;
        serde_json::from_str(&body).map_err(|e| {
            KafkaError::schema(format!("Failed to parse versions of '{subject}': {e}"))
        })
    }

    /// One version of `subject`.
    pub async fn get_subject_version(
        &self,
        subject: &str,
        version: u32,
    ) -> KafkaResult<SchemaDefinition> {
        let body = self
            .http_get(&format!(
                "/subjects/{}/versions/{version}",
                path_segment(subject)
            ))
            .await?;
        serde_json::from_str(&body).map_err(|e| {
            KafkaError::schema(format!(
                "Failed to parse version {version} of '{subject}': {e}"
            ))
        })
    }

    /// One version of `subject` with its references resolved, or the latest
    /// version without `version`.
    pub async fn subject_schema_resolved(
        &self,
        subject: &str,
        version: Option<u32>,
    ) -> KafkaResult<SchemaDefinition> {
        let Some(version) = version else {
            return self.get_latest_subject_schema(subject).await;
        };
        let mut def = self.get_subject_version(subject, version).await?;
        self.resolve_references(&mut def).await?;
        Ok(def)
    }

    /// `subject`'s own compatibility level, `None` when it has none and the
    /// registry-wide default applies (`GET /config/{subject}` answers 404;
    /// `defaultToGlobal=false` keeps newer registries from filling it in).
    pub async fn subject_compatibility_own(&self, subject: &str) -> KafkaResult<Option<String>> {
        let response = self
            .http_response(
                "GET",
                &format!("/config/{}?defaultToGlobal=false", path_segment(subject)),
                None,
            )
            .await?;
        if response.status == 404 {
            return Ok(None);
        }
        if !response.is_success() {
            return Err(registry_error(&response));
        }
        serde_json::from_str::<serde_json::Value>(&response.body)
            .ok()
            .and_then(|v| {
                v.get("compatibilityLevel")
                    .or_else(|| v.get("compatibility"))
                    .and_then(|l| l.as_str())
                    .map(|l| Some(l.to_string()))
            })
            .ok_or_else(|| KafkaError::schema("Unexpected compatibility response"))
    }

    /// Removes `subject`'s own compatibility level, so the registry-wide
    /// default applies again. A subject without one is not an error.
    pub async fn delete_compatibility(&self, subject: &str) -> KafkaResult<()> {
        let response = self
            .http_response(
                "DELETE",
                &format!("/config/{}", path_segment(subject)),
                None,
            )
            .await?;
        if response.is_success() || response.status == 404 {
            Ok(())
        } else {
            Err(registry_error(&response))
        }
    }

    /// Soft-deletes one version of `subject`.
    pub async fn delete_version(&self, subject: &str, version: u32) -> KafkaResult<()> {
        self.http(
            "DELETE",
            &format!("/subjects/{}/versions/{version}", path_segment(subject)),
            None,
        )
        .await
        .map(|_| ())
    }

    /// Every live version of `subject` with its schema text, type and
    /// references, oldest first; empty when the subject does not exist.
    pub async fn subject_versions_with_schemas(
        &self,
        subject: &str,
    ) -> KafkaResult<Vec<SchemaDefinition>> {
        let response = self
            .http_response(
                "GET",
                &format!("/subjects/{}/versions", path_segment(subject)),
                None,
            )
            .await?;
        if response.status == 404 {
            return Ok(Vec::new());
        }
        if !response.is_success() {
            return Err(registry_error(&response));
        }
        let versions: Vec<u32> = serde_json::from_str(&response.body).map_err(|e| {
            KafkaError::schema(format!("Failed to parse versions of '{subject}': {e}"))
        })?;
        let mut out = Vec::with_capacity(versions.len());
        for version in versions {
            out.push(self.get_subject_version(subject, version).await?);
        }
        Ok(out)
    }

    /// Registers `def` (its text, type and references) under `subject`;
    /// returns the schema id.
    pub async fn register_definition(
        &self,
        subject: &str,
        def: &SchemaDefinition,
    ) -> KafkaResult<u32> {
        let response = self
            .http(
                "POST",
                &format!("/subjects/{}/versions", path_segment(subject)),
                Some(&definition_body(def)),
            )
            .await?;
        serde_json::from_str::<serde_json::Value>(&response)
            .ok()
            .and_then(|v| v.get("id").and_then(|id| id.as_u64()))
            .map(|id| id as u32)
            .ok_or_else(|| KafkaError::schema("Unexpected register response"))
    }

    async fn http_get(&self, path: &str) -> KafkaResult<String> {
        self.http("GET", path, None).await
    }

    /// Sends one request; non-2xx responses become errors carrying the
    /// registry's `message`.
    async fn http(&self, method: &str, path: &str, body: Option<&str>) -> KafkaResult<String> {
        let response = self.http_response(method, path, body).await?;
        if !response.is_success() {
            return Err(registry_error(&response));
        }
        Ok(response.body)
    }

    /// Sends one request and returns the response whatever its status.
    async fn http_response(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> KafkaResult<crate::kafka::http::Response> {
        self.send_to(
            &self.base_url,
            method,
            path,
            "application/vnd.schemaregistry.v1+json",
            body,
        )
        .await
    }

    /// [`Self::http_response`] against another API of the same server
    /// (Apicurio's native API), with the same credentials, TLS and timeout.
    async fn http_response_at(
        &self,
        api_url: &str,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> KafkaResult<crate::kafka::http::Response> {
        self.send_to(api_url, method, path, "application/json", body)
            .await
    }

    async fn send_to(
        &self,
        url: &str,
        method: &str,
        path: &str,
        content_type: &str,
        body: Option<&str>,
    ) -> KafkaResult<crate::kafka::http::Response> {
        let mut endpoint = crate::kafka::http::Endpoint::parse(url, 8081)
            .map_err(|e| KafkaError::schema(format!("Schema Registry URL: {e}")))?;
        if let Some(timeout) = self.timeout {
            endpoint = endpoint.with_timeout(timeout);
        }
        endpoint
            .send(method, path, content_type, body)
            .await
            .map_err(|e| {
                KafkaError::schema(format!(
                    "Schema Registry at {} is unreachable: {e}",
                    endpoint.target()
                ))
            })
    }
}

/// What a lookup of a schema id found.
enum IdLookup {
    Found(SchemaDefinition),
    /// The registry has no schema with this id (the error says so).
    NotFound(KafkaError),
}

/// Whether a response says the schema id does not exist: HTTP 404 with the
/// registry error code 40403 ("Schema not found"). A 404 without it (a
/// wrong registry URL path, a proxy) is not taken as an answer about the id.
fn is_schema_not_found(response: &crate::kafka::http::Response) -> bool {
    response.status == 404
        && serde_json::from_str::<serde_json::Value>(&response.body)
            .ok()
            .and_then(|v| v.get("error_code").and_then(serde_json::Value::as_i64))
            == Some(40403)
}

/// The URLs of Apicurio Registry's native API to try, newest first, for a
/// registry whose (compatibility API) base URL is `base_url`.
/// `/apis/ccompat/v6` exists only in Apicurio 2.x (native v2);
/// `/apis/ccompat/v7` in 2.x and 3.x, so v3 is tried before v2.
fn native_api_urls(base_url: &str) -> Vec<String> {
    let base = base_url.trim_end_matches('/');
    if let Some(root) = base.strip_suffix("/apis/ccompat/v6") {
        return vec![format!("{root}/apis/registry/v2")];
    }
    let root = base.strip_suffix("/apis/ccompat/v7").unwrap_or(base);
    vec![
        format!("{root}/apis/registry/v3"),
        format!("{root}/apis/registry/v2"),
    ]
}

/// Whether a native Apicurio API response says the id does not exist: a 404
/// whose error names a missing content, artifact or version
/// (`ContentNotFoundException`, ...). A 404 for an unknown path (the JAX-RS
/// `NotFoundException`, a proxy page) is not an answer about the id.
fn is_native_not_found(response: &crate::kafka::http::Response) -> bool {
    response.status == 404
        && serde_json::from_str::<serde_json::Value>(&response.body)
            .ok()
            .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(str::to_string))
            .is_some_and(|name| {
                name.len() > "NotFoundException".len() && name.ends_with("NotFoundException")
            })
}

/// The artifact type of the first hit of an Apicurio artifact search
/// (`artifactType` in v3, `type` in v2).
fn artifact_type_from_search(body: &str) -> KafkaResult<String> {
    let value: serde_json::Value = serde_json::from_str(body)
        .map_err(|e| KafkaError::schema(format!("Invalid Apicurio search response: {e}")))?;
    value
        .get("artifacts")
        .and_then(|v| v.as_array())
        .and_then(|a| a.first())
        .and_then(|a| a.get("artifactType").or_else(|| a.get("type")))
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .ok_or_else(|| KafkaError::schema("Apicurio Registry did not report the artifact type"))
}

/// The error for a non-2xx registry response.
fn registry_error(response: &crate::kafka::http::Response) -> KafkaError {
    KafkaError::schema(format!(
        "Schema Registry returned {}: {}",
        response.status,
        response.error_message()
    ))
}

/// Request body registering `def` again: its text, its type (AVRO left out,
/// as in [`schema_body`]) and its references.
fn definition_body(def: &SchemaDefinition) -> String {
    schema_body(&def.schema, &def.schema_type, &def.references)
}

/// The `version` of a `GET /subjects/{s}/versions/latest` response.
fn latest_version_number(body: &str) -> Option<i32> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()?
        .get("version")?
        .as_i64()
        .and_then(|v| i32::try_from(v).ok())
        .filter(|v| *v > 0)
}

/// Percent-encodes a subject for use as one URL path segment (subjects
/// such as `common/money.proto` contain slashes). A name that is only dots
/// (`.`, `..`) is encoded too, or the URL would point at a parent path.
pub(crate) fn path_segment(text: &str) -> String {
    if !text.is_empty() && text.bytes().all(|b| b == b'.') {
        return "%2E".repeat(text.len());
    }
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// Request body for registering or checking a schema. AVRO is the
/// registry's default type and is left out. `references` are written as the
/// API defines them (`[{name, subject, version}]`) and left out when empty.
fn schema_body(schema: &str, schema_type: &str, references: &[SchemaReference]) -> String {
    let mut body = serde_json::json!({ "schema": schema });
    if !schema_type.eq_ignore_ascii_case("AVRO") && !schema_type.is_empty() {
        body["schemaType"] = schema_type.to_uppercase().into();
    }
    if !references.is_empty() {
        body["references"] = serde_json::json!(references
            .iter()
            .map(|r| serde_json::json!({
                "name": r.name,
                "subject": r.subject,
                "version": r.version,
            }))
            .collect::<Vec<_>>());
    }
    body.to_string()
}

impl SchemaRegistryClient {
    /// Serializes a record key with the latest schema of `subject`, or
    /// `None` when the subject does not exist (keys are often plain
    /// strings). Text that is not JSON is taken as a JSON string.
    pub async fn encode_key(&self, subject: &str, key: &str) -> KafkaResult<Option<Vec<u8>>> {
        let def = match self.get_latest_subject_schema(subject).await {
            Ok(def) => def,
            Err(e) if e.to_string().contains("returned 404") => return Ok(None),
            Err(e) => return Err(e),
        };
        let json = if serde_json::from_str::<serde_json::Value>(key).is_ok() {
            key.to_string()
        } else {
            serde_json::Value::String(key.to_string()).to_string()
        };
        encode_with_schema(&def, &json).map(Some)
    }

    /// Serializes JSON text with the latest schema of `subject`; returns the
    /// bytes and the schema used.
    pub async fn encode_latest(
        &self,
        subject: &str,
        json_text: &str,
    ) -> KafkaResult<(Vec<u8>, SchemaDefinition)> {
        let def = self.get_latest_subject_schema(subject).await?;
        let bytes = encode_with_schema(&def, json_text)?;
        Ok((bytes, def))
    }
}

/// The schema id a record carries.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum DecodeId {
    /// A four-byte id after the magic byte (Confluent, or Apicurio's
    /// compatibility API).
    Confluent(u32),
    /// An Apicurio global id (an artifact version).
    Global(u64),
    /// An Apicurio content id.
    Content(u64),
}

impl std::fmt::Display for DecodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Confluent(id) => write!(f, "{id}"),
            Self::Global(id) => write!(f, "global {id}"),
            Self::Content(id) => write!(f, "content {id}"),
        }
    }
}

impl DecodeId {
    /// The reference for re-encoding; only Confluent ids have one.
    fn schema_ref(self) -> Option<SchemaRef> {
        match self {
            Self::Confluent(id) => Some(SchemaRef::id(id)),
            _ => None,
        }
    }
}

/// What a headerless eight-byte Apicurio payload id is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ApicurioWireId {
    Global,
    Content,
}

/// The Apicurio id in the record headers for `part`
/// (`apicurio.value.globalId`, `apicurio.key.contentId`, ...): an eight-byte
/// big-endian long. The last such header wins; one of another length is
/// ignored.
fn apicurio_header_id(
    part: crate::codec::proto_local::RecordPart,
    headers: &[(String, Vec<u8>)],
) -> Option<DecodeId> {
    let prefix = match part {
        crate::codec::proto_local::RecordPart::Key => "apicurio.key.",
        crate::codec::proto_local::RecordPart::Value => "apicurio.value.",
    };
    headers.iter().rev().find_map(|(name, value)| {
        let id = u64::from_be_bytes(value.as_slice().try_into().ok()?);
        match name.strip_prefix(prefix)? {
            "globalId" => Some(DecodeId::Global(id)),
            "contentId" => Some(DecodeId::Content(id)),
            _ => None,
        }
    })
}

/// An eight-byte Apicurio id after magic byte 0, and the payload after it.
/// Without `kind` only an id whose high four bytes are zero is taken (as a
/// global id): read as a four-byte id it would be id 0, which registries do
/// not hand out.
fn apicurio_payload_id(bytes: &[u8], kind: Option<ApicurioWireId>) -> Option<(DecodeId, &[u8])> {
    let (&magic, rest) = bytes.split_first()?;
    if magic != 0 || rest.len() < 8 {
        return None;
    }
    let (id, payload) = rest.split_at(8);
    let id = u64::from_be_bytes(id.try_into().ok()?);
    let id = match kind {
        Some(ApicurioWireId::Content) => DecodeId::Content(id),
        Some(ApicurioWireId::Global) => DecodeId::Global(id),
        None if id >> 32 == 0 => DecodeId::Global(id),
        None => return None,
    };
    Some((id, payload))
}

/// A parsed Avro schema with its referenced schemas, or why it is unusable.
type AvroWithReferences =
    KafkaResult<(crate::codec::avro::Schema, Vec<crate::codec::avro::Schema>)>;

/// Decodes Confluent wire-format payloads (magic byte 0, schema id), fetching
/// and caching writer schemas from a Schema Registry when one is configured.
pub struct PayloadDecoder {
    registry: Option<SchemaRegistryClient>,
    /// Parsed Avro schemas (or why one could not be used), by schema id.
    avro: HashMap<DecodeId, AvroWithReferences>,
    /// Parsed Protobuf schemas (or why one could not be used), by schema id.
    proto: HashMap<DecodeId, KafkaResult<crate::codec::proto_schema::ProtoSchema>>,
    /// Schema ids whose lookup failed, with the error, whether the registry
    /// answered that the id does not exist, and when: asked again only
    /// after [`LOOKUP_RETRY_AFTER`], so an unreachable registry does not
    /// cost a timeout on every record.
    failed: HashMap<DecodeId, (String, bool, std::time::Instant)>,
    /// Whether Apicurio's native ids (record headers, eight-byte payload
    /// ids) are read as well.
    apicurio: bool,
    /// What a headerless eight-byte payload id is, when the profile says;
    /// otherwise only ids whose high four bytes are zero are taken as
    /// eight-byte global ids.
    apicurio_wire_id: Option<ApicurioWireId>,
    /// Protobuf message types from local files, by topic
    /// ([`Self::decode_record`]); they win over the registry.
    local: Option<crate::codec::proto_local::LocalProtobuf>,
}

/// Loads the `.proto` files and descriptor sets `config` names from disk
/// and checks its topic rules.
pub fn load_local_protobuf(
    config: &crate::codec::proto_local::ProtobufDecoding,
) -> KafkaResult<crate::codec::proto_local::LocalProtobuf> {
    crate::codec::proto_local::LocalProtobuf::load(
        config,
        &mut crate::files::read_with_canonical_path,
    )
}

/// [`load_local_protobuf`], but files that do not load leave the topics
/// their rules match undecoded with the error in the label instead of
/// failing ([`crate::codec::proto_local::LocalProtobuf::load_or_unavailable`]);
/// the error is returned to warn about once.
pub fn load_local_protobuf_or_unavailable(
    config: &crate::codec::proto_local::ProtobufDecoding,
) -> (crate::codec::proto_local::LocalProtobuf, Option<KafkaError>) {
    crate::codec::proto_local::LocalProtobuf::load_or_unavailable(
        config,
        &mut crate::files::read_with_canonical_path,
    )
}

/// How long a failed schema lookup is remembered.
const LOOKUP_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(60);

impl PayloadDecoder {
    pub fn new(registry_url: Option<&str>) -> Self {
        Self {
            registry: registry_url
                .filter(|u| !u.trim().is_empty())
                .map(SchemaRegistryClient::new),
            avro: HashMap::new(),
            proto: HashMap::new(),
            failed: HashMap::new(),
            local: None,
            apicurio: false,
            apicurio_wire_id: None,
        }
    }

    /// Enable Apicurio native wire formats.
    pub fn with_apicurio(mut self, enabled: bool) -> Self {
        self.apicurio = enabled;
        self
    }

    /// Reads every payload with magic byte 0 as an eight-byte Apicurio id of
    /// this kind (`"global"` or `"content"`); `None` or another value keeps
    /// four-byte ids. Has an effect only with [`Self::with_apicurio`].
    pub fn with_apicurio_wire_id(mut self, kind: Option<&str>) -> Self {
        self.apicurio_wire_id = match kind {
            Some("global") => Some(ApicurioWireId::Global),
            Some("content") => Some(ApicurioWireId::Content),
            _ => None,
        };
        self
    }

    /// Decodes the topics `local` has rules for with its message types
    /// (see [`Self::decode_record`]).
    pub fn with_local_protobuf(mut self, local: crate::codec::proto_local::LocalProtobuf) -> Self {
        self.local = Some(local);
        self
    }

    /// Whether this decoder can decode anything: it has a Schema Registry
    /// or local Protobuf types.
    pub fn is_active(&self) -> bool {
        self.registry.is_some() || self.local.is_some()
    }

    /// Decodes a key or value of `topic`: with the local Protobuf type a
    /// rule names for it, else like [`Self::decode`] (wire format through
    /// the registry). `None` when neither applies.
    pub async fn decode_record(
        &mut self,
        topic: &str,
        part: crate::codec::proto_local::RecordPart,
        bytes: &[u8],
    ) -> Option<DecodedPayload> {
        self.decode_record_with_headers(topic, part, bytes, &[])
            .await
    }

    /// Decode using record headers when Apicurio serde places the ID there.
    pub async fn decode_record_with_headers(
        &mut self,
        topic: &str,
        part: crate::codec::proto_local::RecordPart,
        bytes: &[u8],
        headers: &[(String, Vec<u8>)],
    ) -> Option<DecodedPayload> {
        if let Some(decoded) = self
            .local
            .as_ref()
            .and_then(|local| local.decode(topic, part, bytes))
        {
            return Some(decoded);
        }
        if self.apicurio {
            if let Some(id) = apicurio_header_id(part, headers) {
                // The id is in the header; the payload is the bare encoding.
                return self.decode_payload(id, bytes.to_vec()).await;
            }
        }
        self.decode(bytes).await
    }

    /// Decode an explicitly selected format, trying configured registry wire formats first in auto mode.
    pub async fn decode_format(
        &mut self,
        topic: &str,
        part: crate::codec::proto_local::RecordPart,
        bytes: &[u8],
        headers: &[(String, Vec<u8>)],
        format: crate::codec::formats::Format,
    ) -> DecodedPayload {
        if format == crate::codec::formats::Format::Auto && self.registry.is_some() {
            // Local topic rules remain available through the existing -D path.
            let decoded = if self.apicurio {
                if let Some(id) = apicurio_header_id(part, headers) {
                    self.decode_payload(id, bytes.to_vec()).await
                } else {
                    self.decode(bytes).await
                }
            } else {
                self.decode(bytes).await
            };
            if let Some(mut decoded) = decoded {
                if decoded.detected_format().is_none() {
                    decoded.label.push_str(" [registry wire]");
                }
                if decoded.failed() {
                    decoded.text = crate::codec::formats::hex(bytes);
                }
                return decoded;
            }
        }
        let _ = topic;
        crate::codec::formats::decode(format, bytes)
    }

    /// Gives every Schema Registry request at most `timeout` (`--timeout`).
    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.registry = self.registry.map(|r| r.with_timeout(timeout));
        self
    }

    /// `None` when `bytes` has no wire-format header.
    pub async fn decode(&mut self, bytes: &[u8]) -> Option<DecodedPayload> {
        if self.apicurio {
            if let Some((id, payload)) = apicurio_payload_id(bytes, self.apicurio_wire_id) {
                return self.decode_payload(id, payload.to_vec()).await;
            }
        }
        let wire = parse_confluent_wire_format(bytes)?;
        self.decode_payload(DecodeId::Confluent(wire.schema_id), wire.payload)
            .await
    }

    async fn decode_payload(&mut self, id: DecodeId, payload: Vec<u8>) -> Option<DecodedPayload> {
        let text_body = || String::from_utf8_lossy(&payload).into_owned();
        let Some(registry) = &self.registry else {
            return Some(DecodedPayload {
                text: text_body(),
                label: format!("schema {id} (no Schema Registry in this profile)"),
                schema_ref: None,
                error: None,
            });
        };
        // Only a registry that answered "no such schema" makes it a poison
        // record; a timeout or an outage may pass.
        let failed = |error: &str, not_found: bool| DecodedPayload {
            text: text_body(),
            label: format!("schema {id} (lookup failed: {error})"),
            schema_ref: None,
            error: Some(DecodeError {
                message: format!("lookup failed: {error}"),
                poison: not_found,
            }),
        };
        if let Some((error, not_found, at)) = self.failed.get(&id) {
            if at.elapsed() < LOOKUP_RETRY_AFTER {
                return Some(failed(error, *not_found));
            }
        }
        let lookup = match registry.lookup_decode_id(id).await {
            Ok(IdLookup::Found(def)) => Ok(def),
            Ok(IdLookup::NotFound(e)) => Err((e, true)),
            Err(e) => Err((e, false)),
        };
        let def = match lookup {
            Ok(def) => {
                self.failed.remove(&id);
                def
            }
            Err((e, not_found)) => {
                let error = e.to_string();
                let payload = failed(&error, not_found);
                self.failed
                    .insert(id, (error, not_found, std::time::Instant::now()));
                return Some(payload);
            }
        };
        match def.schema_type.to_ascii_uppercase().as_str() {
            "AVRO" => {
                let parsed = self
                    .avro
                    .entry(id)
                    .or_insert_with(|| parse_avro_with_references(&def));
                Some(match parsed {
                    Ok((schema, refs)) => {
                        match crate::codec::avro::decode_with(schema, refs, &payload) {
                            Ok(value) => DecodedPayload {
                                text: value.to_string(),
                                label: format!("AVRO schema {id}"),
                                schema_ref: id.schema_ref(),
                                error: None,
                            },
                            Err(e) => DecodedPayload {
                                text: text_body(),
                                label: format!("AVRO schema {id} (decode failed: {e})"),
                                schema_ref: id.schema_ref(),
                                error: Some(DecodeError {
                                    message: format!("decode failed: {e}"),
                                    poison: true,
                                }),
                            },
                        }
                    }
                    Err(e) => DecodedPayload {
                        text: text_body(),
                        label: format!("AVRO schema {id} (unusable schema: {e})"),
                        schema_ref: id.schema_ref(),
                        error: Some(DecodeError {
                            message: format!("unusable schema: {e}"),
                            poison: true,
                        }),
                    },
                })
            }
            "JSON" => Some(DecodedPayload {
                text: text_body(),
                label: format!("JSON schema {id}"),
                schema_ref: id.schema_ref(),
                error: None,
            }),
            "PROTOBUF" => {
                let parsed = self.proto.entry(id).or_insert_with(|| {
                    crate::codec::proto_schema::ProtoSchema::parse_with_imports(
                        &def.schema,
                        &def.resolved_references,
                    )
                });
                let typed = match parsed {
                    Ok(schema) => crate::codec::proto_schema::read_message_indexes(&payload)
                        .and_then(|(indexes, body)| {
                            let value = schema.decode(&indexes, body)?;
                            let name = schema.message_name(&indexes).unwrap_or_default();
                            Ok((value, name))
                        })
                        .map_err(|e| e.to_string()),
                    Err(e) => Err(format!("unusable schema: {e}")),
                };
                Some(match typed {
                    Ok((value, name)) => DecodedPayload {
                        text: value.to_string(),
                        label: format!("PROTOBUF schema {id} ({name})"),
                        schema_ref: id.schema_ref().map(|mut r| {
                            r.message = Some(name).filter(|n| !n.is_empty());
                            r
                        }),
                        error: None,
                    },
                    // Fall back to field numbers.
                    Err(reason) => {
                        match crate::codec::protobuf::skip_message_indexes(&payload)
                            .and_then(crate::codec::protobuf::decode_raw)
                        {
                            Ok(value) => DecodedPayload {
                                text: value.to_string(),
                                label: format!("PROTOBUF schema {id} (fields by number: {reason})"),
                                schema_ref: id.schema_ref(),
                                error: None,
                            },
                            Err(e) => DecodedPayload {
                                text: text_body(),
                                label: format!("PROTOBUF schema {id} (decode failed: {e})"),
                                schema_ref: id.schema_ref(),
                                error: Some(DecodeError {
                                    message: format!("decode failed: {e}"),
                                    poison: true,
                                }),
                            },
                        }
                    }
                })
            }
            other => Some(DecodedPayload {
                text: text_body(),
                label: format!("{other} schema {id} (not decoded)"),
                schema_ref: id.schema_ref(),
                error: None,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A Schema Registry stand-in answering GETs from `routes` (path, body).
    async fn mock_registry(routes: Vec<(&'static str, String)>) -> String {
        mock_registry_with_status(
            routes
                .into_iter()
                .map(|(path, body)| (path, "200 OK", body))
                .collect(),
        )
        .await
    }

    /// [`mock_registry`] with a status line per route.
    async fn mock_registry_with_status(
        routes: Vec<(&'static str, &'static str, String)>,
    ) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let text = String::from_utf8_lossy(&request);
                let path = text.split_whitespace().nth(1).unwrap_or("");
                let (status, body) = match routes.iter().find(|(p, _, _)| *p == path) {
                    Some((_, status, body)) => (*status, body.clone()),
                    None => (
                        "404 Not Found",
                        r#"{"error_code":40401,"message":"not found"}"#.to_string(),
                    ),
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn apicurio_ids_in_headers_and_payload_use_native_api() {
        use crate::codec::proto_local::RecordPart;
        let schema = r#"{"type":"record","name":"Example","fields":[{"name":"n","type":"int"}]}"#;
        let url = mock_registry(vec![
            (
                "/apis/registry/v2/search/artifacts?globalId=42&limit=1",
                r#"{"artifacts":[{"type":"AVRO"}]}"#.into(),
            ),
            (
                "/apis/registry/v2/search/artifacts?contentId=43&limit=1",
                r#"{"artifacts":[{"type":"AVRO"}]}"#.into(),
            ),
            (
                "/apis/registry/v3/search/artifacts?globalId=42&limit=1",
                r#"{"artifacts":[{"artifactType":"AVRO"}]}"#.into(),
            ),
            (
                "/apis/registry/v3/search/artifacts?contentId=43&limit=1",
                r#"{"artifacts":[{"artifactType":"AVRO"}]}"#.into(),
            ),
            (
                "/apis/registry/v3/ids/contentIds/4294967297?returnArtifactType=true",
                schema.into(),
            ),
            (
                "/apis/registry/v3/search/artifacts?contentId=4294967297&limit=1",
                r#"{"artifacts":[{"artifactType":"AVRO"}]}"#.into(),
            ),
            (
                "/apis/registry/v2/ids/globalIds/42?returnArtifactType=true",
                schema.into(),
            ),
            (
                "/apis/registry/v2/ids/contentIds/43?returnArtifactType=true",
                schema.into(),
            ),
            (
                "/apis/registry/v3/ids/globalIds/42?returnArtifactType=true",
                schema.into(),
            ),
            (
                "/apis/registry/v3/ids/contentIds/43?returnArtifactType=true",
                schema.into(),
            ),
        ])
        .await;
        for version in [6, 7] {
            let base = format!("{url}/apis/ccompat/v{version}");
            let mut decoder = PayloadDecoder::new(Some(&base)).with_apicurio(true);
            for (part, name, id) in [
                (RecordPart::Value, "apicurio.value.globalId", 42u64),
                (RecordPart::Key, "apicurio.key.contentId", 43),
            ] {
                let headers = vec![(name.to_string(), id.to_be_bytes().to_vec())];
                let decoded = decoder
                    .decode_record_with_headers("t", part, &[84], &headers)
                    .await
                    .unwrap();
                assert_eq!(decoded.text, r#"{"n":42}"#);
                assert!(decoded.error.is_none());
            }
            let mut wire = vec![0];
            wire.extend_from_slice(&42u64.to_be_bytes());
            wire.push(84);
            assert_eq!(decoder.decode(&wire).await.unwrap().text, r#"{"n":42}"#);
        }
    }

    #[tokio::test]
    async fn explicitly_selected_eight_byte_content_id_can_exceed_u32() {
        let schema = r#"{"type":"record","name":"Example","fields":[{"name":"n","type":"int"}]}"#;
        let url = mock_registry(vec![
            (
                "/apis/registry/v3/ids/contentIds/4294967297?returnArtifactType=true",
                schema.into(),
            ),
            (
                "/apis/registry/v3/search/artifacts?contentId=4294967297&limit=1",
                r#"{"artifacts":[{"artifactType":"AVRO"}]}"#.into(),
            ),
        ])
        .await;
        let mut decoder = PayloadDecoder::new(Some(&url))
            .with_apicurio(true)
            .with_apicurio_wire_id(Some("content"));
        let mut bytes = vec![0];
        bytes.extend_from_slice(&4294967297u64.to_be_bytes());
        bytes.push(84);
        assert_eq!(decoder.decode(&bytes).await.unwrap().text, r#"{"n":42}"#);
    }

    const EXAMPLE_AVRO: &str =
        r#"{"type":"record","name":"Example","fields":[{"name":"n","type":"int"}]}"#;

    #[test]
    fn native_api_follows_the_compatibility_api_version() {
        assert_eq!(
            native_api_urls("http://r:8080/apis/ccompat/v6"),
            ["http://r:8080/apis/registry/v2"]
        );
        assert_eq!(
            native_api_urls("https://u:p@r/apis/ccompat/v7/"),
            [
                "https://u:p@r/apis/registry/v3",
                "https://u:p@r/apis/registry/v2"
            ]
        );
        assert_eq!(
            native_api_urls("http://r:8080"),
            [
                "http://r:8080/apis/registry/v3",
                "http://r:8080/apis/registry/v2"
            ]
        );
    }

    #[test]
    fn apicurio_ids_are_read_from_eight_byte_headers_only() {
        use crate::codec::proto_local::RecordPart;
        let header = |name: &str, value: Vec<u8>| (name.to_string(), value);
        let headers = vec![
            header("apicurio.value.globalId", 7u64.to_be_bytes().to_vec()),
            header("apicurio.key.contentId", 8u64.to_be_bytes().to_vec()),
            // Four bytes: not an Apicurio id, ignored.
            header("apicurio.value.contentId", vec![0, 0, 0, 9]),
        ];
        assert_eq!(
            apicurio_header_id(RecordPart::Value, &headers),
            Some(DecodeId::Global(7))
        );
        assert_eq!(
            apicurio_header_id(RecordPart::Key, &headers),
            Some(DecodeId::Content(8))
        );
        assert_eq!(apicurio_header_id(RecordPart::Key, &headers[..1]), None);
    }

    #[test]
    fn a_four_byte_id_is_not_taken_for_an_eight_byte_one() {
        let confluent = crate::codec::schema::encode_confluent_wire_format(7, &[1, 2, 3, 4, 5]);
        assert_eq!(apicurio_payload_id(&confluent, None), None);
        let mut legacy = vec![0];
        legacy.extend_from_slice(&7u64.to_be_bytes());
        legacy.push(84);
        assert_eq!(
            apicurio_payload_id(&legacy, None),
            Some((DecodeId::Global(7), &[84][..]))
        );
        assert_eq!(
            apicurio_payload_id(&confluent, Some(ApicurioWireId::Content)).map(|(id, _)| id),
            Some(DecodeId::Content(0x0000_0007_0102_0304))
        );
        assert_eq!(apicurio_payload_id(&[0, 0, 0], None), None);
        assert_eq!(apicurio_payload_id(&[1; 12], None), None);
    }

    #[tokio::test]
    async fn confluent_ids_still_use_the_compatibility_api() {
        use crate::codec::proto_local::RecordPart;
        let url = mock_registry(vec![(
            "/schemas/ids/7",
            serde_json::json!({ "schema": EXAMPLE_AVRO }).to_string(),
        )])
        .await;
        let headers = vec![(
            "apicurio.value.globalId".to_string(),
            42u64.to_be_bytes().to_vec(),
        )];
        let bytes = crate::codec::schema::encode_confluent_wire_format(7, &[84]);
        // Without the Apicurio flavour its headers are ignored; with it, a
        // four-byte id still goes to the compatibility API.
        for apicurio in [false, true] {
            let mut decoder = PayloadDecoder::new(Some(&url)).with_apicurio(apicurio);
            let headers: &[(String, Vec<u8>)] = if apicurio { &[] } else { &headers };
            let decoded = decoder
                .decode_record_with_headers("t", RecordPart::Value, &bytes, headers)
                .await
                .unwrap();
            assert_eq!(decoded.text, r#"{"n":42}"#, "apicurio: {apicurio}");
            assert_eq!(decoded.schema_ref, Some(SchemaRef::id(7)));
        }
    }

    #[tokio::test]
    async fn the_v2_api_is_used_when_v3_is_not_served() {
        let url = mock_registry_with_status(vec![
            (
                "/apis/registry/v3/ids/globalIds/42?returnArtifactType=true",
                "404 Not Found",
                r#"{"error_code":404,"name":"NotFoundException","message":"RESTEASY003210"}"#
                    .into(),
            ),
            (
                "/apis/registry/v2/ids/globalIds/42?returnArtifactType=true",
                "200 OK",
                EXAMPLE_AVRO.into(),
            ),
            (
                "/apis/registry/v2/search/artifacts?globalId=42&limit=1",
                "200 OK",
                r#"{"artifacts":[{"type":"AVRO"}]}"#.into(),
            ),
        ])
        .await;
        let mut decoder =
            PayloadDecoder::new(Some(&format!("{url}/apis/ccompat/v7"))).with_apicurio(true);
        let mut bytes = vec![0];
        bytes.extend_from_slice(&42u64.to_be_bytes());
        bytes.push(84);
        let decoded = decoder.decode(&bytes).await.unwrap();
        assert_eq!(decoded.text, r#"{"n":42}"#);
        assert_eq!(decoded.label, "AVRO schema global 42");
        assert_eq!(decoded.schema_ref, None);
    }

    #[tokio::test]
    async fn only_a_missing_apicurio_id_is_a_poison_record() {
        use crate::codec::proto_local::RecordPart;
        let url = mock_registry_with_status(vec![
            (
                "/apis/registry/v3/ids/contentIds/5?returnArtifactType=true",
                "404 Not Found",
                r#"{"status":404,"name":"ContentNotFoundException","detail":"No content"}"#.into(),
            ),
            (
                "/apis/registry/v3/ids/contentIds/6?returnArtifactType=true",
                "503 Service Unavailable",
                r#"{"message":"busy"}"#.into(),
            ),
        ])
        .await;
        let mut decoder =
            PayloadDecoder::new(Some(&format!("{url}/apis/ccompat/v7"))).with_apicurio(true);
        // 5: the registry has no such content. 6: it failed. 7: neither
        // native API version is served (plain 404s).
        for (id, poison) in [(5u64, true), (6, false), (7, false)] {
            let headers = vec![(
                "apicurio.value.contentId".to_string(),
                id.to_be_bytes().to_vec(),
            )];
            let decoded = decoder
                .decode_record_with_headers("t", RecordPart::Value, &[84], &headers)
                .await
                .unwrap();
            let error = decoded.error.unwrap();
            assert_eq!(error.poison, poison, "content {id}: {error}");
        }
    }

    #[tokio::test]
    async fn ccompat_base_path_is_used_for_subjects_and_ids() {
        let url = mock_registry(vec![
            ("/apis/ccompat/v7/subjects", r#"["orders-value"]"#.into()),
            (
                "/apis/ccompat/v7/schemas/ids/5",
                r#"{"schema":"\"string\""}"#.into(),
            ),
        ])
        .await;
        let registry = SchemaRegistryClient::new(format!("{url}/apis/ccompat/v7/"));
        assert_eq!(
            registry.list_subjects().await.unwrap(),
            vec!["orders-value"]
        );
        assert_eq!(
            registry.get_schema_by_id(5).await.unwrap().schema,
            r#""string""#
        );
    }

    #[tokio::test]
    async fn json_schema_ref_to_another_subject_is_validated() {
        let money = r#"{"type":"object","required":["amount"],"properties":{"amount":{"type":"number","minimum":0}}}"#;
        let order = r#"{"type":"object","properties":{"total":{"$ref":"money.json"}}}"#;
        let url = mock_registry(vec![
            (
                "/subjects/orders-value/versions/latest",
                serde_json::json!({
                    "subject": "orders-value", "version": 1, "id": 7,
                    "schemaType": "JSON", "schema": order,
                    "references": [{"name": "money.json", "subject": "money", "version": 2}]
                })
                .to_string(),
            ),
            (
                "/subjects/money/versions/2",
                serde_json::json!({"subject": "money", "version": 2, "id": 6, "schemaType": "JSON", "schema": money})
                    .to_string(),
            ),
        ])
        .await;
        let client = SchemaRegistryClient::new(url);
        let def = client
            .get_latest_subject_schema("orders-value")
            .await
            .unwrap();
        assert_eq!(def.resolved_reference_names, vec!["money.json".to_string()]);
        assert!(encode_with_schema(&def, r#"{"total":{"amount":5}}"#).is_ok());
        let err = encode_with_schema(&def, r#"{"total":{"amount":-5}}"#).unwrap_err();
        assert!(err.to_string().contains("$.total.amount"), "{err}");
    }

    #[tokio::test]
    async fn own_compatibility_tells_inherited_from_set() {
        let url = mock_registry(vec![
            (
                "/config/orders-value?defaultToGlobal=false",
                r#"{"compatibilityLevel":"FULL"}"#.to_string(),
            ),
            (
                "/subjects/orders-value/versions",
                "[1,2]".to_string(),
            ),
            (
                "/subjects/orders-value/versions/1",
                r#"{"subject":"orders-value","version":1,"id":5,"schema":"\"string\""}"#
                    .to_string(),
            ),
            (
                "/subjects/orders-value/versions/2",
                r#"{"subject":"orders-value","version":2,"id":9,"schemaType":"JSON","schema":"{}"}"#
                    .to_string(),
            ),
        ])
        .await;
        let client = SchemaRegistryClient::new(url);
        assert_eq!(
            client
                .subject_compatibility_own("orders-value")
                .await
                .unwrap(),
            Some("FULL".to_string())
        );
        // 404: no level of its own.
        assert_eq!(
            client.subject_compatibility_own("other").await.unwrap(),
            None
        );
        let versions = client
            .subject_versions_with_schemas("orders-value")
            .await
            .unwrap();
        let ids: Vec<u32> = versions.iter().map(|v| v.id).collect();
        assert_eq!(ids, vec![5, 9]);
        assert!(client
            .subject_versions_with_schemas("missing")
            .await
            .unwrap()
            .is_empty());
    }

    #[test]
    fn re_registration_body_keeps_type_and_references() {
        let def = SchemaDefinition {
            id: 3,
            schema: "{}".into(),
            schema_type: "JSON".into(),
            version: Some(1),
            subject: Some("s".into()),
            references: vec![SchemaReference {
                name: "m.json".into(),
                subject: "m".into(),
                version: 2,
            }],
            resolved_references: vec![],
            resolved_reference_names: vec![],
        };
        let body: serde_json::Value = serde_json::from_str(&definition_body(&def)).unwrap();
        assert_eq!(body["schemaType"], "JSON");
        assert_eq!(body["references"][0]["subject"], "m");
        let avro = SchemaDefinition {
            schema_type: "AVRO".into(),
            references: vec![],
            ..def
        };
        let body: serde_json::Value = serde_json::from_str(&definition_body(&avro)).unwrap();
        assert!(body.get("schemaType").is_none());
        assert!(body.get("references").is_none());
    }

    #[test]
    fn schema_bodies_carry_references_as_the_api_writes_them() {
        let refs = vec![SchemaReference {
            name: "com.acme.Money".into(),
            subject: "money".into(),
            version: 4,
        }];
        let body: serde_json::Value =
            serde_json::from_str(&schema_body("{}", "AVRO", &refs)).unwrap();
        assert!(body.get("schemaType").is_none());
        assert_eq!(
            body["references"],
            serde_json::json!([{"name": "com.acme.Money", "subject": "money", "version": 4}])
        );
        let body: serde_json::Value =
            serde_json::from_str(&schema_body("syntax = \"proto3\";", "protobuf", &[])).unwrap();
        assert_eq!(body["schemaType"], "PROTOBUF");
        assert!(body.get("references").is_none());
    }

    #[tokio::test]
    async fn latest_references_resolve_to_a_number() {
        let url = mock_registry(vec![(
            "/subjects/money/versions/latest",
            serde_json::json!({"subject": "money", "version": 3, "id": 11, "schema": "{}"})
                .to_string(),
        )])
        .await;
        let client = SchemaRegistryClient::new(url);
        let mut refs = vec![
            SchemaReference::parse_spec("m.json=money:latest").unwrap(),
            SchemaReference::parse_spec("n.json=money:1").unwrap(),
        ];
        client.resolve_reference_versions(&mut refs).await.unwrap();
        assert_eq!((refs[0].version, refs[1].version), (3, 1));
        let mut missing = vec![SchemaReference::parse_spec("x=nope:latest").unwrap()];
        let err = client
            .resolve_reference_versions(&mut missing)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("nope"), "{err}");
    }

    #[tokio::test]
    async fn test_schema_registry_client_cache() {
        let client = SchemaRegistryClient::new("http://127.0.0.1:8081").with_cached_schema(
            SchemaDefinition {
                id: 100,
                schema: r#"{"type":"record","name":"User","fields":[{"name":"id","type":"long"}]}"#
                    .to_string(),
                schema_type: "AVRO".to_string(),
                version: Some(1),
                subject: Some("users-value".to_string()),
                references: Vec::new(),
                resolved_references: Vec::new(),
                resolved_reference_names: Vec::new(),
            },
        );

        let def = client
            .get_schema_by_id(100)
            .await
            .expect("Cache hit expected");
        assert_eq!(def.id, 100);
        assert_eq!(def.schema_type, "AVRO");
        assert!(def.schema.contains("User"));
    }

    #[test]
    fn subjects_are_encoded_as_one_path_segment() {
        assert_eq!(path_segment("orders-value"), "orders-value");
        assert_eq!(path_segment("common/money.proto"), "common%2Fmoney.proto");
        assert_eq!(path_segment(".."), "%2E%2E");
        assert_eq!(path_segment("."), "%2E");
        assert_eq!(path_segment("a..b"), "a..b");
    }
}

#[cfg(test)]
mod decoder_tests {
    use super::*;
    use crate::codec::schema::encode_confluent_wire_format;

    #[tokio::test]
    async fn auto_tries_wire_only_with_registry_and_preserves_transient_failure() {
        use crate::codec::formats::Format;
        use crate::codec::proto_local::RecordPart;
        let bytes = encode_confluent_wire_format(9, b"{}");
        let mut no_registry = PayloadDecoder::new(None);
        let plain = no_registry
            .decode_format("t", RecordPart::Value, &bytes, &[], Format::Auto)
            .await;
        assert_ne!(plain.detected_format(), Some("registry"));
        let mut registry = PayloadDecoder::new(Some("http://127.0.0.1:1"))
            .with_timeout(std::time::Duration::from_secs(2));
        let failed = registry
            .decode_format("t", RecordPart::Value, &bytes, &[], Format::Auto)
            .await;
        assert_eq!(failed.detected_format(), Some("registry"));
        assert!(failed.failed());
        assert!(!failed.error.unwrap().poison);
        assert!(failed.text.starts_with("hex:"));
    }

    #[tokio::test]
    async fn a_failed_schema_lookup_is_not_repeated_for_every_record() {
        // Nothing listens on port 1: every lookup fails.
        let mut decoder = PayloadDecoder::new(Some("http://127.0.0.1:1"))
            .with_timeout(std::time::Duration::from_secs(2));
        let bytes = encode_confluent_wire_format(9, b"{}");
        let first = decoder.decode(&bytes).await.unwrap();
        assert!(first.label.contains("lookup failed"), "{}", first.label);
        assert!(first.failed());
        let error = first.error.clone().unwrap();
        assert!(error.message.starts_with("lookup failed: "), "{error}");
        // An unreachable registry says nothing about the record.
        assert!(!error.poison);
        let (_, _, at) = decoder.failed[&DecodeId::Confluent(9)].clone();
        let second = decoder.decode(&bytes).await.unwrap();
        assert_eq!(second.label, first.label);
        assert_eq!(second.error, first.error);
        // Answered from the remembered failure, not a new request.
        assert_eq!(decoder.failed[&DecodeId::Confluent(9)].2, at);
    }

    /// A registry answering every request with `status` and `body`.
    async fn registry_answering(status: &'static str, body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn only_a_schema_the_registry_does_not_have_makes_a_poison_record() {
        let bytes = encode_confluent_wire_format(9, b"{}");
        for (status, body, poison) in [
            (
                "404 Not Found",
                r#"{"error_code":40403,"message":"Schema 9 not found"}"#,
                true,
            ),
            // A 404 that is not about the id (wrong path, a proxy).
            (
                "404 Not Found",
                r#"{"error_code":40401,"message":"Subject not found"}"#,
                false,
            ),
            ("404 Not Found", "<html>nothing here</html>", false),
            (
                "500 Internal Server Error",
                r#"{"error_code":50001,"message":"store error"}"#,
                false,
            ),
        ] {
            let url = registry_answering(status, body).await;
            let mut decoder = PayloadDecoder::new(Some(&url));
            let decoded = decoder.decode(&bytes).await.unwrap();
            let error = decoded.error.unwrap();
            assert!(error.message.starts_with("lookup failed: "), "{error}");
            assert_eq!(error.poison, poison, "{status} {body}: {error}");
            // The remembered failure keeps the answer.
            let again = decoder.decode(&bytes).await.unwrap();
            assert_eq!(again.error.unwrap().poison, poison);
        }
        // `get_schema_by_id` still reports a missing id as an error.
        let url = registry_answering(
            "404 Not Found",
            r#"{"error_code":40403,"message":"Schema 9 not found"}"#,
        )
        .await;
        let err = SchemaRegistryClient::new(&url)
            .get_schema_by_id(9)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("404") && err.contains("Schema 9 not found"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn payload_decoder_renders_avro_from_a_cached_schema() {
        let def = SchemaDefinition {
            id: 7,
            schema: r#"{"type":"record","name":"R","fields":[{"name":"n","type":"int"}]}"#.into(),
            schema_type: "AVRO".into(),
            version: None,
            subject: None,
            references: Vec::new(),
            resolved_references: Vec::new(),
            resolved_reference_names: Vec::new(),
        };
        let mut decoder = PayloadDecoder {
            registry: Some(SchemaRegistryClient::new("http://unused").with_cached_schema(def)),
            avro: HashMap::new(),
            proto: HashMap::new(),
            failed: HashMap::new(),
            local: None,
            apicurio: false,
            apicurio_wire_id: None,
        };
        // zig-zag 21 = 42
        let bytes = encode_confluent_wire_format(7, &[84]);
        let decoded = decoder.decode(&bytes).await.unwrap();
        assert_eq!(decoded.text, r#"{"n":42}"#);
        assert_eq!(decoded.label, "AVRO schema 7");
        assert_eq!(decoded.schema_ref, Some(SchemaRef::id(7)));
        assert_eq!(decoded.error, None);
        assert!(decoder.decode(b"plain text").await.is_none());
        // A big-endian long key (5) is not schema id 0: no lookup, no failure.
        assert!(decoder.decode(&5i64.to_be_bytes()).await.is_none());
        // Bytes that do not match the schema: the raw body and the reason.
        let broken = encode_confluent_wire_format(7, &[]);
        let decoded = decoder.decode(&broken).await.unwrap();
        assert!(decoded.failed());
        assert!(
            decoded
                .error
                .as_ref()
                .is_some_and(|e| e.message.starts_with("decode failed: ") && e.poison),
            "{:?}",
            decoded.error
        );
        assert!(
            decoded.label.contains("(decode failed: "),
            "{}",
            decoded.label
        );

        let proto = SchemaDefinition {
            id: 8,
            schema: "message M { int32 n = 1; }".into(),
            schema_type: "PROTOBUF".into(),
            version: None,
            subject: None,
            references: Vec::new(),
            resolved_references: Vec::new(),
            resolved_reference_names: Vec::new(),
        };
        let mut decoder = PayloadDecoder {
            registry: Some(SchemaRegistryClient::new("http://unused").with_cached_schema(proto)),
            avro: HashMap::new(),
            proto: HashMap::new(),
            failed: HashMap::new(),
            local: None,
            apicurio: false,
            apicurio_wire_id: None,
        };
        // Message index list [0], then field 1 = 42.
        let bytes = encode_confluent_wire_format(8, &[0x00, 0x08, 42]);
        let decoded = decoder.decode(&bytes).await.unwrap();
        assert_eq!(decoded.text, r#"{"n":42}"#);
        assert_eq!(decoded.label, "PROTOBUF schema 8 (M)");
        assert!(!decoded.failed());
        assert_eq!(
            decoded.schema_ref,
            Some(SchemaRef {
                id: 8,
                message: Some("M".into())
            })
        );

        let mut offline = PayloadDecoder::new(None);
        let json = encode_confluent_wire_format(3, br#"{"a":1}"#);
        let decoded = offline.decode(&json).await.unwrap();
        assert_eq!(decoded.text, r#"{"a":1}"#);
        assert!(decoded.label.contains("no Schema Registry"));
        assert_eq!(decoded.schema_ref, None);
        // Nothing was tried, so nothing failed.
        assert!(!decoded.failed());
    }

    #[tokio::test]
    async fn local_protobuf_rules_win_and_other_topics_fall_back() {
        use crate::codec::proto_local::{
            LocalProtobuf, ProtoTopicRule, ProtobufDecoding, RecordPart,
        };
        let config = ProtobufDecoding {
            proto_files: vec!["m.proto".into()],
            topics: vec![ProtoTopicRule {
                topic: "events.*".into(),
                value_type: Some("M".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut read = |_: &std::path::Path| {
            Ok((
                std::path::PathBuf::from("m.proto"),
                b"message M { int32 n = 1; }".to_vec(),
            ))
        };
        let local = LocalProtobuf::load(&config, &mut read).unwrap();
        let mut decoder = PayloadDecoder::new(None).with_local_protobuf(local);
        assert!(decoder.is_active());
        // Raw protobuf, and the same behind a wire-format header.
        for bytes in [
            vec![0x08, 42],
            encode_confluent_wire_format(8, &[0x00, 0x08, 42]),
        ] {
            let decoded = decoder
                .decode_record("events.a", RecordPart::Value, &bytes)
                .await
                .unwrap();
            assert_eq!(decoded.text, r#"{"n":42}"#);
            assert_eq!(decoded.label, "PROTOBUF M (local)");
        }
        // Keys, and other topics, go the registry way.
        assert!(decoder
            .decode_record("events.a", RecordPart::Key, &[0x08, 42])
            .await
            .is_none());
        let wire = encode_confluent_wire_format(3, br#"{"a":1}"#);
        let decoded = decoder
            .decode_record("other", RecordPart::Value, &wire)
            .await
            .unwrap();
        assert!(decoded.label.contains("no Schema Registry"));
        assert!(!PayloadDecoder::new(None).is_active());
    }
}
