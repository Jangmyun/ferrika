//! AKHQ (`application.yml`): `akhq.connections.<name>` with a Kafka
//! client `properties` map, `schema-registry`, and `connect` and `ksqldb`
//! lists.

use serde_json::Value;

use super::common::{finish, rest_url, Context, Draft};
use super::yaml::{flatten, get, get_any, list, str_any, str_at};
use super::ImportReport;
use crate::error::{KafkaError, KafkaResult};

pub(super) fn parse(text: &str, ctx: &Context<'_>) -> KafkaResult<ImportReport> {
    let root = super::yaml::load(text, ctx)?;
    let Some(Value::Object(connections)) = get(&root, "akhq").and_then(|a| get(a, "connections"))
    else {
        return Err(KafkaError::config(format!(
            "'{}' has no `akhq.connections`; is it an AKHQ configuration?",
            ctx.origin
        )));
    };
    let mut report = ImportReport::default();
    for (name, connection) in connections {
        let mut draft = Draft::new(name.clone());
        draft.props = flatten(get(connection, "properties"));

        if let Some(registry) = get(connection, "schema-registry").filter(|r| r.is_object()) {
            let kind = str_at(registry, "type").unwrap_or_else(|| "confluent".into());
            if kind.eq_ignore_ascii_case("confluent") {
                draft.schema_registry_url = rest_url(
                    str_at(registry, "url"),
                    str_at(registry, "basic-auth-username"),
                    str_at(registry, "basic-auth-password"),
                    "Schema Registry",
                    &mut draft.warnings,
                );
                if get(registry, "properties")
                    .is_some_and(|p| p.as_object().is_some_and(|m| !m.is_empty()))
                {
                    draft.warn("schema-registry.properties (TLS stores and other client settings) were not taken over");
                }
            } else {
                draft.warn(format!(
                    "The Schema Registry is of type '{kind}'; only Confluent-compatible \
                     registries are supported, so it was left out"
                ));
            }
        }
        draft.connect_url =
            first_service(connection, "connect", "Kafka Connect", &mut draft.warnings);
        draft.ksql_url = first_service(connection, "ksqldb", "ksqlDB", &mut draft.warnings);
        match finish(draft, ctx) {
            Ok(candidate) => report.candidates.push(candidate),
            Err(skipped) => report.skipped.push(skipped),
        }
    }
    Ok(report)
}

/// The first entry of a `connect:` / `ksqldb:` list as a URL with its
/// basic-auth credentials; the profile has one of each, so later entries
/// become a warning.
fn first_service(
    connection: &Value,
    key: &str,
    what: &str,
    warnings: &mut Vec<String>,
) -> Option<String> {
    let entries = list(get(connection, key));
    let first = entries.first()?;
    if entries.len() > 1 {
        let names: Vec<String> = entries[1..]
            .iter()
            .map(|e| str_at(e, "name").unwrap_or_else(|| "(unnamed)".into()))
            .collect();
        warnings.push(format!(
            "A profile holds one {what} server; took '{}', left out {}",
            str_at(first, "name").unwrap_or_else(|| "(unnamed)".into()),
            names.join(", ")
        ));
    }
    if get_any(
        first,
        &[
            "ssl-trust-store",
            "ssl-key-store",
            "ssl-truststore",
            "ssl-keystore",
        ],
    )
    .is_some()
    {
        warnings.push(format!(
            "The {what} server's Java key/trust store (JKS/PKCS12) was not taken over; export it \
             to PEM"
        ));
    }
    rest_url(
        str_at(first, "url"),
        str_any(first, &["basic-auth-username", "username"]),
        str_any(first, &["basic-auth-password", "password"]),
        what,
        warnings,
    )
}
