//! Kafbat UI (`application.yml`, `dynamic_config.yaml`): `kafka.clusters`
//! entries with `name`, `bootstrapServers`, `readOnly`, a `properties`
//! map, Schema Registry, Kafka Connect and ksqlDB settings. The same
//! settings as environment variables (`KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS`,
//! from an `.env` file or a docker-compose `environment:` block) are read
//! too.

use serde_json::{Map, Value};

use super::common::{finish, rest_url, Context, Draft};
use super::yaml::{flatten, get, list, str_at, strings, truthy};
use super::ImportReport;
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::profile::split_url_credentials;

const ENV_PREFIX: &str = "KAFKA_CLUSTERS_";

pub(super) fn parse(text: &str, ctx: &Context<'_>) -> KafkaResult<ImportReport> {
    let yaml = super::yaml::load(text, ctx);
    let clusters_in = |root: &Value| get(root, "kafka").and_then(|k| get(k, "clusters")).cloned();
    let clusters = match &yaml {
        Ok(root) => clusters_in(root),
        Err(_) => None,
    };
    let clusters = match clusters {
        Some(clusters) => clusters,
        None if text.contains(ENV_PREFIX) => env_clusters(text, ctx),
        None => {
            yaml?;
            return Err(KafkaError::config(format!(
                "'{}' has neither `kafka.clusters` nor KAFKA_CLUSTERS_<n>_* variables; is it a \
                 Kafbat UI configuration?",
                ctx.origin
            )));
        }
    };

    let mut report = ImportReport::default();
    for (i, cluster) in list(Some(&clusters)).into_iter().enumerate() {
        let name = str_at(cluster, "name").unwrap_or_else(|| format!("kafbat-{}", i + 1));
        let mut draft = Draft::new(name);
        draft.props = flatten(get(cluster, "properties"));
        draft.set_default("bootstrap.servers", str_at(cluster, "bootstrapServers"));
        draft.read_only = truthy(get(cluster, "readOnly"));

        // Mapped as client properties so a profile that can hold Java
        // stores picks them up; until then the property mapping notes them.
        if let Some(ssl) = get(cluster, "ssl") {
            draft.set_default("ssl.truststore.location", str_at(ssl, "truststoreLocation"));
            draft.set_default("ssl.truststore.password", str_at(ssl, "truststorePassword"));
        }

        let registries = strings(get(cluster, "schemaRegistry"));
        if let Some(first) = registries.first() {
            if registries.len() > 1 {
                // The URL without a login it may carry.
                let (shown, _) = split_url_credentials(first);
                draft.warn(format!(
                    "Took the first of {} Schema Registry URLs ({shown})",
                    registries.len()
                ));
            }
            let auth = get(cluster, "schemaRegistryAuth");
            draft.schema_registry_url = rest_url(
                Some(first.clone()),
                auth.and_then(|a| str_at(a, "username")),
                auth.and_then(|a| str_at(a, "password")),
                "Schema Registry",
                &mut draft.warnings,
            );
        }
        if get(cluster, "schemaRegistrySsl").is_some() {
            draft.warn(
                "schemaRegistrySsl (Java key/trust stores) was not taken over; export them to PEM",
            );
        }

        let connects = list(get(cluster, "kafkaConnect"));
        if let Some(first) = connects.first() {
            if connects.len() > 1 {
                let others: Vec<String> = connects[1..]
                    .iter()
                    .map(|c| str_at(c, "name").unwrap_or_else(|| "(unnamed)".into()))
                    .collect();
                draft.warn(format!(
                    "A profile holds one Kafka Connect server; took '{}', left out {}",
                    str_at(first, "name").unwrap_or_else(|| "(unnamed)".into()),
                    others.join(", ")
                ));
            }
            if get(first, "keystoreLocation").is_some() {
                draft.warn(
                    "The Kafka Connect key store (JKS/PKCS12) was not taken over; export it to PEM",
                );
            }
            draft.connect_url = rest_url(
                str_at(first, "address"),
                str_at(first, "username"),
                str_at(first, "password"),
                "Kafka Connect",
                &mut draft.warnings,
            );
        }

        if let Some(url) = str_at(cluster, "ksqldbServer") {
            let auth = get(cluster, "ksqldbServerAuth");
            draft.ksql_url = rest_url(
                Some(url),
                auth.and_then(|a| str_at(a, "username")),
                auth.and_then(|a| str_at(a, "password")),
                "ksqlDB",
                &mut draft.warnings,
            );
        }
        if get(cluster, "ksqldbServerSsl").is_some() {
            draft.warn(
                "ksqldbServerSsl (Java key/trust stores) was not taken over; export them to PEM",
            );
        }
        match finish(draft, ctx) {
            Ok(candidate) => report.candidates.push(candidate),
            Err(skipped) => report.skipped.push(skipped),
        }
    }
    Ok(report)
}

/// `KAFKA_CLUSTERS_<n>_<PATH>=value` lines (also `KEY: value`,
/// `- KEY=value` and `export KEY=value`) as the `kafka.clusters` tree:
/// `_` separates levels, numbers are list indexes and everything after
/// `PROPERTIES_` is one client property (`SASL_JAAS_CONFIG` is
/// `sasl.jaas.config`).
fn env_clusters(text: &str, ctx: &Context<'_>) -> Value {
    let mut root = Map::new();
    for line in text.lines() {
        let mut item = line.trim();
        item = item.strip_prefix('-').map_or(item, str::trim_start);
        item = item.strip_prefix("export ").map_or(item, str::trim_start);
        item = strip_quotes(item);
        let Some(rest) = item.strip_prefix(ENV_PREFIX) else {
            continue;
        };
        let Some(split) = rest.find(['=', ':']) else {
            continue;
        };
        let path = rest[..split].trim();
        let value = ctx.expand(strip_quotes(rest[split + 1..].trim()));
        if path.is_empty() || !path.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            continue;
        }
        let tokens: Vec<&str> = path.split('_').filter(|t| !t.is_empty()).collect();
        insert_env(&mut root, &tokens, value);
    }
    Value::Object(root)
}

fn insert_env(map: &mut Map<String, Value>, tokens: &[&str], value: String) {
    let Some((first, rest)) = tokens.split_first() else {
        return;
    };
    let key = first.to_ascii_lowercase();
    if rest.is_empty() {
        map.insert(key, Value::String(value));
        return;
    }
    if key == "properties" {
        let property = rest
            .iter()
            .map(|t| t.to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join(".");
        let entry = map.entry(key).or_insert_with(|| Value::Object(Map::new()));
        if let Value::Object(props) = entry {
            props.insert(property, Value::String(value));
        }
        return;
    }
    let entry = map.entry(key).or_insert_with(|| Value::Object(Map::new()));
    if let Value::Object(child) = entry {
        insert_env(child, rest, value);
    }
}

fn strip_quotes(text: &str) -> &str {
    let t = text.trim();
    for q in ['"', '\''] {
        if t.len() >= 2 && t.starts_with(q) && t.ends_with(q) {
            return &t[1..t.len() - 1];
        }
    }
    t
}
