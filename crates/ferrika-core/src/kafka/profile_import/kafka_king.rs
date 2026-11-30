//! Kafka-King (`~/.kafka-king/config.yaml`, or an exported connection
//! list): a `connects` list whose entries have a name, bootstrap servers,
//! TLS and SASL settings, Kerberos and SSH-tunnel fields. The Schema
//! Registry is set once for all connections (`schema_registry`).
//!
//! The YAML file spells fields as lowercase Go field names
//! (`bootstrapservers`, `saslmechanism`); JSON exports may use the JSON
//! tags (`bootstrap_servers`, `sasl_mechanism`). Lookups accept both.

use serde_json::Value;

use super::common::{finish, rest_url, Context, Draft};
use super::yaml::{get, get_any, list, norm, scalar, str_any, str_at, strings, truthy};
use super::{ImportReport, SkippedEntry};
use crate::error::{KafkaError, KafkaResult};

pub(super) fn parse(text: &str, ctx: &Context<'_>) -> KafkaResult<ImportReport> {
    let root = super::yaml::load(text, ctx)?;
    let connects: Vec<&Value> = match &root {
        Value::Array(items) => items.iter().collect(),
        _ if get(&root, "connects").is_some() => list(get(&root, "connects")),
        // A single exported connection.
        _ if get(&root, "bootstrap_servers").is_some() => vec![&root],
        _ => {
            return Err(KafkaError::config(format!(
                "'{}' has no `connects:` list; is it a Kafka-King configuration?",
                ctx.origin
            )))
        }
    };
    let registry = get_any(&root, &["schema_registry", "schemaRegistry"])
        .filter(|r| r.is_object())
        .and_then(|r| {
            let url = str_at(r, "url")?;
            Some((
                url,
                str_any(r, &["user", "username"]),
                str_any(r, &["pass", "password", "pwd"]),
            ))
        });

    let mut report = ImportReport::default();
    for (i, connect) in connects.into_iter().enumerate() {
        let name = str_at(connect, "name").unwrap_or_else(|| format!("kafka-king-{}", i + 1));
        let mut draft = Draft::new(name.clone());
        let servers = strings(get(connect, "bootstrap_servers"));
        if servers.is_empty() {
            report.skipped.push(SkippedEntry {
                name,
                reason: "no bootstrap servers".into(),
            });
            continue;
        }
        draft.set("bootstrap.servers", Some(servers.join(",")));
        let user = str_any(connect, &["sasl_user", "sasl_username"]);
        let sasl = truthy(get(connect, "sasl")) || user.is_some();
        let tls = truthy(get(connect, "tls"));
        let protocol = match (sasl, tls) {
            (true, true) => "SASL_SSL",
            (true, false) => "SASL_PLAINTEXT",
            (false, true) => "SSL",
            (false, false) => "PLAINTEXT",
        };
        draft.set("security.protocol", Some(protocol.into()));
        if sasl {
            draft.set(
                "sasl.mechanism",
                Some(str_at(connect, "sasl_mechanism").unwrap_or_else(|| "PLAIN".into())),
            );
            draft.set("sasl.username", user);
            draft.set(
                "sasl.password",
                str_any(connect, &["sasl_pwd", "sasl_password"]),
            );
        }
        if tls {
            draft.set("ssl.ca.location", str_at(connect, "tls_ca_file"));
            draft.set("ssl.certificate.location", str_at(connect, "tls_cert_file"));
            draft.set("ssl.key.location", str_at(connect, "tls_key_file"));
            if truthy(get(connect, "skipTLSVerify")) {
                draft.warn(
                    "skipTLSVerify turns off certificate verification; Ferrika always verifies \
                     the broker certificate",
                );
            }
        }
        // GSSAPI is reported by the common checks.
        let gssapi =
            str_at(connect, "sasl_mechanism").is_some_and(|m| m.eq_ignore_ascii_case("GSSAPI"));
        if has_kerberos(connect) && !gssapi {
            draft.warn(
                "Kerberos settings are not supported; the profile will not connect until it uses \
                 another SASL mechanism",
            );
        }
        if truthy(get(connect, "use_ssh")) {
            let host = str_at(connect, "ssh_host")
                .map(|h| format!(" through {h}"))
                .unwrap_or_default();
            draft.warn(format!(
                "The connection goes through an SSH tunnel{host}, which Ferrika does not open; \
                 start the tunnel yourself and point the profile at its local port"
            ));
        }
        if let Some((url, user, password)) = &registry {
            draft.schema_registry_url = rest_url(
                Some(url.clone()),
                user.clone(),
                password.clone(),
                "Schema Registry",
                &mut draft.warnings,
            );
            draft.warn("Kafka-King's Schema Registry setting applies to all its connections; it was added to this profile");
        }
        match finish(draft, ctx) {
            Ok(candidate) => report.candidates.push(candidate),
            Err(skipped) => report.skipped.push(skipped),
        }
    }
    Ok(report)
}

/// Any non-empty `kerberos*` field.
fn has_kerberos(connect: &Value) -> bool {
    connect.as_object().is_some_and(|map| {
        map.iter().any(|(k, v)| {
            norm(k).starts_with("kerberos") && scalar(v).is_some_and(|s| s != "false")
        })
    })
}
