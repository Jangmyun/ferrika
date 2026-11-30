//! What every source shares: the draft a parser fills in and the checks
//! that turn it into a [`ProfileCandidate`].

use std::collections::BTreeMap;

use super::{EnvLookup, ImportOptions, ImportSource, ProfileCandidate, SkippedEntry};
use crate::kafka::config::{OAuthMethod, SaslMechanism, SecurityProtocol};
use crate::kafka::jaas;
use crate::kafka::profile::{
    split_url_credentials, url_credentials, url_with_basic_auth, ClusterProfile,
};

/// The source being read.
pub(super) struct Context<'a> {
    pub source: ImportSource,
    /// File path, or `-` for standard input.
    pub origin: String,
    env: Option<EnvLookup<'a>>,
}

impl<'a> Context<'a> {
    pub fn new(source: ImportSource, origin: &str, options: &ImportOptions<'a>) -> Self {
        Self {
            source,
            origin: origin.to_string(),
            env: options.env,
        }
    }

    /// `${VAR}` placeholders resolved when the import was asked to;
    /// otherwise the text as it is.
    pub fn expand(&self, text: &str) -> String {
        match self.env {
            Some(env) => expand_placeholders(text, env),
            None => text.to_string(),
        }
    }

    /// The description imported profiles get (a path, no secrets).
    pub fn description(&self) -> String {
        let origin = if self.origin == "-" {
            "pasted text"
        } else {
            &self.origin
        };
        format!("Imported from {} ({origin})", self.source)
    }

    /// The file name without its extension (`client` for
    /// `/etc/client.properties`), `pasted` for standard input.
    pub fn file_stem(&self) -> String {
        if self.origin == "-" {
            return "pasted".to_string();
        }
        std::path::Path::new(&self.origin)
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| self.source.name().to_string())
    }
}

/// One connection as a parser read it, before the common checks.
#[derive(Default)]
pub(super) struct Draft {
    /// The connection's name in the source.
    pub source_name: String,
    /// Java client / librdkafka properties.
    pub props: BTreeMap<String, String>,
    /// Format-specific REST URLs (with `user:password@` when the source
    /// had basic-auth credentials); they win over the properties.
    pub schema_registry_url: Option<String>,
    pub connect_url: Option<String>,
    pub ksql_url: Option<String>,
    pub read_only: bool,
    pub warnings: Vec<String>,
    pub active: bool,
}

impl Draft {
    pub fn new(source_name: impl Into<String>) -> Self {
        Self {
            source_name: source_name.into(),
            ..Self::default()
        }
    }

    /// Sets a property unless `value` is empty.
    pub fn set(&mut self, key: &str, value: Option<String>) {
        if let Some(value) = value.filter(|v| !v.trim().is_empty()) {
            self.props.insert(key.to_string(), value.trim().to_string());
        }
    }

    /// Sets a property the source's own fields name, unless the
    /// properties map already has a value for it.
    pub fn set_default(&mut self, key: &str, value: Option<String>) {
        if !has_value(&self.props, key) {
            self.set(key, value);
        }
    }

    pub fn warn(&mut self, text: impl Into<String>) {
        self.warnings.push(text.into());
    }
}

/// `url` with HTTP basic-auth credentials in it. A user without a password
/// keeps an empty password, which [`finish`] reports as missing. When the
/// credentials cannot go into the URL (no `scheme://`, such as an
/// unexpanded `${VAR}`, or credentials already in it), the URL stays as it
/// is and `warnings` says so (`what` names the service; never the values).
pub(super) fn rest_url(
    url: Option<String>,
    user: Option<String>,
    password: Option<String>,
    what: &str,
    warnings: &mut Vec<String>,
) -> Option<String> {
    let url = url.filter(|u| !u.trim().is_empty())?.trim().to_string();
    let Some(user) = user.filter(|u| !u.is_empty()) else {
        return Some(url);
    };
    match url_with_basic_auth(&url, &user, password.as_deref().unwrap_or_default()) {
        Some(with_auth) => Some(with_auth),
        None => {
            warnings.push(format!(
                "The {what} basic-auth login (user '{user}') could not be added to its URL \
                 (it has no scheme:// or holds a login already); set it after the import"
            ));
            Some(url)
        }
    }
}

/// A secret value the import cannot use: empty, a `${VAR}` placeholder or
/// a mask (`****`, `<redacted>`).
pub(super) fn unusable_secret(value: &str) -> bool {
    let v = value.trim();
    v.is_empty()
        || v.contains("${")
        || v.chars().all(|c| c == '*')
        || v.eq_ignore_ascii_case("<redacted>")
}

/// Turns a draft into a candidate: maps the properties, applies the
/// format's own fields and checks secrets and unsupported settings.
pub(super) fn finish(
    mut draft: Draft,
    ctx: &Context<'_>,
) -> Result<ProfileCandidate, SkippedEntry> {
    let skipped = |reason: String| SkippedEntry {
        name: draft_name(&draft.source_name),
        reason,
    };
    let props = &mut draft.props;
    if !has_value(props, "bootstrap.servers") {
        if let Some(list) = props.get("metadata.broker.list").cloned() {
            props.insert("bootstrap.servers".into(), list);
        }
    }
    if !has_value(props, "bootstrap.servers") {
        return Err(skipped("no bootstrap servers".into()));
    }
    let mut warnings = std::mem::take(&mut draft.warnings);
    jaas_checks(props, &mut warnings);
    tls_checks(props, &mut warnings);

    let name = super::normalize_name(&draft.source_name);
    let (mut profile, notes) =
        ClusterProfile::from_property_map(&name, props).map_err(|e| skipped(e.to_string()))?;
    warnings.extend(notes);
    if draft.schema_registry_url.is_some() {
        profile.schema_registry_url = draft.schema_registry_url.take();
    }
    if draft.connect_url.is_some() {
        profile.connect_url = draft.connect_url.take();
    }
    if draft.ksql_url.is_some() {
        profile.ksql_url = draft.ksql_url.take();
    }
    profile.read_only = draft.read_only;
    profile.description = Some(ctx.description());
    protocol_checks(&profile, &mut warnings);

    let missing = secret_checks(&mut profile);
    placeholder_warnings(&profile, &mut warnings);
    if matches!(ctx.source, ImportSource::Akhq | ImportSource::Kafbat) {
        container_host_warnings(&profile.bootstrap_servers, &mut warnings);
    }
    Ok(ProfileCandidate {
        name: name.clone(),
        source_name: draft.source_name,
        profile,
        warnings,
        missing_secrets: missing,
        active_in_source: draft.active,
    })
}

/// Whether `key` is set to something other than blanks.
fn has_value(props: &BTreeMap<String, String>, key: &str) -> bool {
    props.get(key).is_some_and(|v| !v.trim().is_empty())
}

/// SASL settings under a protocol that does not use them: Kafka clients
/// ignore SASL unless `security.protocol` is SASL_PLAINTEXT or SASL_SSL.
fn protocol_checks(profile: &ClusterProfile, warnings: &mut Vec<String>) {
    let Some(mechanism) = profile.sasl_mechanism else {
        return;
    };
    if matches!(
        profile.security_protocol,
        SecurityProtocol::Plaintext | SecurityProtocol::Ssl
    ) {
        warnings.push(format!(
            "SASL ({}) is set but security.protocol is {}, so the login is not used; set the \
             protocol to SASL_SSL or SASL_PLAINTEXT if the cluster needs it",
            mechanism.as_str(),
            profile.security_protocol.as_str().to_ascii_uppercase()
        ));
    }
}

fn draft_name(name: &str) -> String {
    if name.is_empty() {
        "(unnamed)".to_string()
    } else {
        name.to_string()
    }
}

/// The SASL mechanism from the login module when the file names none, and
/// a warning for Kerberos.
fn jaas_checks(props: &mut BTreeMap<String, String>, warnings: &mut Vec<String>) {
    let mechanism = props
        .get("sasl.mechanism")
        .or_else(|| props.get("sasl.mechanisms"))
        .filter(|m| !m.is_empty())
        .cloned();
    let module = props
        .get("sasl.jaas.config")
        .and_then(|j| jaas::login_module(j))
        .unwrap_or_default();
    let kerberos = module.ends_with("Krb5LoginModule")
        || mechanism
            .as_deref()
            .is_some_and(|m| m.eq_ignore_ascii_case("GSSAPI"))
        || props.keys().any(|k| k.starts_with("sasl.kerberos."));
    if kerberos {
        let principal = props
            .get("sasl.jaas.config")
            .and_then(|j| jaas::value(j, "principal"))
            .or_else(|| props.get("sasl.kerberos.principal").cloned());
        warnings.push(match principal {
            Some(p) => format!(
                "Kerberos (GSSAPI, principal {p}) is not supported; the profile will not connect \
                 until it uses another SASL mechanism"
            ),
            None => "Kerberos (GSSAPI) is not supported; the profile will not connect until it \
                     uses another SASL mechanism"
                .to_string(),
        });
    }
    let modules = props
        .get("sasl.jaas.config")
        .map_or(0, |j| jaas::module_count(j));
    if modules > 1 {
        warnings.push(format!(
            "sasl.jaas.config names {modules} login modules; Kafka clients take one, so only \
             the first was read"
        ));
    }
    if mechanism.is_some() || module.is_empty() {
        return;
    }
    let inferred = if module.ends_with("ScramLoginModule") {
        warnings.push(
            "The file names no SASL mechanism for its ScramLoginModule; assumed SCRAM-SHA-512 \
             (change it if the cluster uses SCRAM-SHA-256)"
                .to_string(),
        );
        "SCRAM-SHA-512"
    } else if module.ends_with("PlainLoginModule") {
        "PLAIN"
    } else if module.ends_with("OAuthBearerLoginModule") || module.ends_with("IAMLoginModule") {
        "OAUTHBEARER"
    } else {
        return;
    };
    props.insert("sasl.mechanism".into(), inferred.into());
}

/// Certificate checks the file turns off; profiles always verify.
fn tls_checks(props: &BTreeMap<String, String>, warnings: &mut Vec<String>) {
    if props
        .get("ssl.endpoint.identification.algorithm")
        .is_some_and(|v| v.trim().is_empty() || v.trim().eq_ignore_ascii_case("none"))
    {
        warnings.push(
            "The file turns off host name verification (ssl.endpoint.identification.algorithm); \
             Ferrika always verifies it"
                .to_string(),
        );
    }
    if props
        .get("enable.ssl.certificate.verification")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("false"))
    {
        warnings.push(
            "The file turns off certificate verification; Ferrika always verifies the broker \
             certificate"
                .to_string(),
        );
    }
}

/// Drops secrets the import cannot use and lists what the user still has
/// to enter.
fn secret_checks(profile: &mut ClusterProfile) -> Vec<String> {
    let mut missing = Vec::new();
    let mut check = |value: &mut Option<String>, what: &str| {
        if value.as_deref().is_some_and(unusable_secret) {
            *value = None;
            missing.push(what.to_string());
        }
    };
    check(&mut profile.sasl_password, "SASL password");
    check(&mut profile.ssl_key_password, "SSL key password");
    check(
        &mut profile.ssl_truststore_password,
        "SSL truststore password",
    );
    check(&mut profile.ssl_keystore_password, "SSL keystore password");
    check(&mut profile.oauth_client_secret, "OAuth client secret");
    let password_mechanism = matches!(
        profile.sasl_mechanism,
        Some(SaslMechanism::Plain | SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512)
    );
    if password_mechanism
        && profile.sasl_username.is_some()
        && profile.sasl_password.is_none()
        && !missing.iter().any(|m| m == "SASL password")
    {
        missing.push("SASL password".to_string());
    }
    if profile.sasl_mechanism == Some(SaslMechanism::Oauthbearer)
        && profile.oauth_method != Some(OAuthMethod::AwsMskIam)
        && profile.oauth_client_id.is_some()
        && profile.oauth_client_secret.is_none()
        && !missing.iter().any(|m| m == "OAuth client secret")
    {
        missing.push("OAuth client secret".to_string());
    }
    for (url, what) in [
        (&mut profile.schema_registry_url, "Schema Registry"),
        (&mut profile.connect_url, "Kafka Connect"),
        (&mut profile.ksql_url, "ksqlDB"),
    ] {
        let Some(current) = url.as_deref() else {
            continue;
        };
        let Some((user, password)) = url_credentials(current) else {
            continue;
        };
        if unusable_secret(&password) {
            let (bare, _) = split_url_credentials(current);
            *url = Some(bare);
            missing.push(format!("{what} password (user '{user}')"));
        }
    }
    missing
}

/// Settings that still hold a `${VAR}` placeholder (secrets were already
/// dropped by [`secret_checks`]).
fn placeholder_warnings(profile: &ClusterProfile, warnings: &mut Vec<String>) {
    let Ok(serde_json::Value::Object(fields)) = serde_json::to_value(profile) else {
        return;
    };
    for (field, value) in fields {
        let serde_json::Value::String(text) = value else {
            continue;
        };
        let names = placeholder_names(&text);
        if !names.is_empty() {
            warnings.push(format!(
                "{field} holds the placeholder {}; edit the profile, or import again with \
                 --expand-env",
                names.join(", ")
            ));
        }
    }
}

/// `${VAR}` names in `text` (`${VAR:default}` gives `VAR`).
fn placeholder_names(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else { break };
        let inner = &after[..end];
        let name = inner.split(':').next().unwrap_or(inner);
        out.push(format!("${{{name}}}"));
        rest = &after[end + 1..];
    }
    out
}

/// Replaces `${VAR}`, `${VAR:default}` and `${VAR:-default}` with `env`'s
/// value or the default; a placeholder with neither stays.
pub(super) fn expand_placeholders(text: &str, env: &dyn Fn(&str) -> Option<String>) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let inner = &after[..end];
        let (name, default) = match inner.split_once(':') {
            Some((name, default)) => (name, Some(default.strip_prefix('-').unwrap_or(default))),
            None => (inner, None),
        };
        match env(name.trim()).or_else(|| default.map(str::to_string)) {
            Some(value) => out.push_str(&value),
            None => out.push_str(&rest[start..start + 2 + end + 1]),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// Brokers named like a container (`kafka:29092`): reachable inside the
/// tool's Docker network, rarely from a desktop.
fn container_host_warnings(bootstrap: &str, warnings: &mut Vec<String>) {
    let internal: Vec<&str> = bootstrap
        .split(',')
        .map(str::trim)
        .filter(|server| {
            let host = server.rsplit_once(':').map_or(*server, |(h, _)| h);
            !host.is_empty()
                && !host.contains('.')
                && !host.starts_with('[')
                && !host.contains("${")
                && !host.eq_ignore_ascii_case("localhost")
        })
        .collect();
    if !internal.is_empty() {
        warnings.push(format!(
            "{} looks like a container-internal host name; change it to an address this \
             machine can reach",
            internal.join(", ")
        ));
    }
}
