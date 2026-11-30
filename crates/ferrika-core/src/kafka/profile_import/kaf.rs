//! kaf (`~/.kaf/config`): a `clusters` list with `brokers`, `SASL`, `TLS`,
//! `security-protocol` and Schema Registry settings, and `current-cluster`.

use super::common::{finish, Context, Draft};
use super::yaml::{get, list, str_any, str_at, strings, truthy};
use super::{ImportReport, SkippedEntry};
use crate::error::{KafkaError, KafkaResult};

pub(super) fn parse(text: &str, ctx: &Context<'_>) -> KafkaResult<ImportReport> {
    let root = super::yaml::load(text, ctx)?;
    if get(&root, "clusters").is_none() {
        return Err(KafkaError::config(format!(
            "'{}' has no `clusters:` list; is it a kaf configuration?",
            ctx.origin
        )));
    }
    let current = str_at(&root, "current-cluster");
    let mut report = ImportReport::default();
    for (i, cluster) in list(get(&root, "clusters")).into_iter().enumerate() {
        let name = str_at(cluster, "name").unwrap_or_else(|| format!("kaf-{}", i + 1));
        let mut draft = Draft::new(name.clone());
        draft.active = current.as_deref() == Some(name.as_str());
        let brokers = strings(get(cluster, "brokers"));
        if brokers.is_empty() {
            report.skipped.push(SkippedEntry {
                name,
                reason: "no brokers".into(),
            });
            continue;
        }
        draft.set("bootstrap.servers", Some(brokers.join(",")));

        let sasl = get(cluster, "SASL").filter(|v| v.is_object());
        let tls = get(cluster, "TLS").filter(|v| v.is_object());
        if let Some(sasl) = sasl {
            let mechanism = str_at(sasl, "mechanism");
            draft.set("sasl.mechanism", mechanism.clone());
            draft.set("sasl.username", str_at(sasl, "username"));
            draft.set("sasl.password", str_at(sasl, "password"));
            let client_id = str_any(sasl, &["clientID", "clientId"]);
            if client_id.is_some() {
                draft.set("sasl.oauthbearer.method", Some("oidc".into()));
            }
            draft.set("sasl.oauthbearer.client.id", client_id);
            draft.set(
                "sasl.oauthbearer.client.secret",
                str_at(sasl, "clientSecret"),
            );
            draft.set(
                "sasl.oauthbearer.token.endpoint.url",
                str_any(sasl, &["tokenURL", "tokenUrl"]),
            );
            let scopes = strings(get(sasl, "scopes"));
            if !scopes.is_empty() {
                draft.set("sasl.oauthbearer.scope", Some(scopes.join(" ")));
            }
            if str_at(sasl, "token").is_some() {
                draft.warn(
                    "SASL.token (a fixed OAuth token) is not supported; the profile needs OIDC \
                     client credentials instead",
                );
            }
        }
        if let Some(tls) = tls {
            draft.set("ssl.ca.location", str_at(tls, "cafile"));
            draft.set("ssl.certificate.location", str_at(tls, "clientfile"));
            draft.set("ssl.key.location", str_at(tls, "clientkeyfile"));
            if truthy(get(tls, "insecure")) {
                draft.warn(
                    "TLS.insecure turns off certificate verification; Ferrika always verifies \
                     the broker certificate",
                );
            }
        }
        let protocol = str_at(cluster, "security-protocol").or_else(|| {
            let has_sasl = sasl.is_some_and(|s| {
                str_at(s, "mechanism").is_some() || str_at(s, "username").is_some()
            });
            match (has_sasl, tls.is_some()) {
                (true, true) => Some("SASL_SSL".to_string()),
                (true, false) => Some("SASL_PLAINTEXT".to_string()),
                (false, true) => Some("SSL".to_string()),
                (false, false) => None,
            }
        });
        draft.set("security.protocol", protocol);

        if let Some(url) = str_at(cluster, "schema-registry-url") {
            draft.set("schema.registry.url", Some(url));
            if let Some(creds) = get(cluster, "schema-registry-credentials") {
                if let Some(user) = str_at(creds, "username") {
                    let password = str_at(creds, "password").unwrap_or_default();
                    draft.set("basic.auth.user.info", Some(format!("{user}:{password}")));
                }
            }
        }
        match finish(draft, ctx) {
            Ok(candidate) => report.candidates.push(candidate),
            Err(skipped) => report.skipped.push(skipped),
        }
    }
    Ok(report)
}
