//! YAML loading and loose field lookups shared by the YAML sources.
//!
//! Tools spell the same field differently (`bootstrapServers`,
//! `bootstrap-servers`, `bootstrap_servers`, `bootstrapservers`), so
//! lookups compare names without case, `-` and `_`.

use std::collections::BTreeMap;

use serde_json::Value;

use super::common::Context;
use crate::error::{KafkaError, KafkaResult};

/// Parses YAML (JSON is YAML too) into a JSON value, resolving `${VAR}`
/// placeholders when the import expands them. Anchors and merge keys
/// work; the parser's budget limits depth and alias expansion.
pub(super) fn load(text: &str, ctx: &Context<'_>) -> KafkaResult<Value> {
    let mut options = serde_saphyr::Options::default();
    // Error messages must not quote the file: it may hold passwords.
    options.with_snippet = false;
    let mut value: Value = serde_saphyr::from_str_with_options(text, options).map_err(|e| {
        KafkaError::config(format!(
            "'{}' is not valid YAML: {}",
            ctx.origin,
            first_line(&e.to_string())
        ))
    })?;
    expand(&mut value, ctx);
    Ok(value)
}

fn first_line(text: &str) -> &str {
    text.lines().next().unwrap_or(text)
}

fn expand(value: &mut Value, ctx: &Context<'_>) {
    match value {
        Value::String(text) if text.contains("${") => *text = ctx.expand(text),
        Value::Array(items) => items.iter_mut().for_each(|v| expand(v, ctx)),
        Value::Object(map) => map.values_mut().for_each(|v| expand(v, ctx)),
        _ => {}
    }
}

/// A field name without case, `-`, `_` and `.`.
pub(super) fn norm(key: &str) -> String {
    key.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// The field `key` of an object: the exact name first, then any spelling.
pub(super) fn get<'v>(value: &'v Value, key: &str) -> Option<&'v Value> {
    let map = value.as_object()?;
    if let Some(v) = map.get(key) {
        return Some(v);
    }
    let wanted = norm(key);
    map.iter().find(|(k, _)| norm(k) == wanted).map(|(_, v)| v)
}

/// The first of `keys` that is present.
pub(super) fn get_any<'v>(value: &'v Value, keys: &[&str]) -> Option<&'v Value> {
    keys.iter().find_map(|k| get(value, k))
}

/// A scalar as text (numbers and booleans too); `None` for empty text,
/// null, lists and maps.
pub(super) fn scalar(value: &Value) -> Option<String> {
    let text = match value {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return None,
    };
    (!text.is_empty()).then_some(text)
}

/// The scalar field `key`.
pub(super) fn str_at(value: &Value, key: &str) -> Option<String> {
    get(value, key).and_then(scalar)
}

/// The first scalar field of `keys`.
pub(super) fn str_any(value: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| str_at(value, k))
}

/// A list of strings given as a YAML list or as comma-separated text.
pub(super) fn strings(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::Array(items)) => items.iter().filter_map(scalar).collect(),
        Some(other) => scalar(other)
            .map(|text| {
                text.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default(),
        None => Vec::new(),
    }
}

/// Whether a flag is on: `true`, `"true"`, `"enable"`, `"yes"`, `1`.
pub(super) fn truthy(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64().is_some_and(|n| n != 0),
        Some(Value::String(s)) => matches!(
            s.trim().to_ascii_lowercase().as_str(),
            "true" | "yes" | "on" | "1" | "enable" | "enabled"
        ),
        _ => false,
    }
}

/// A list: a YAML list, or a map keyed `0`, `1`, ... (environment
/// variable form), in index order.
pub(super) fn list(value: Option<&Value>) -> Vec<&Value> {
    match value {
        Some(Value::Array(items)) => items.iter().collect(),
        Some(Value::Object(map))
            if !map.is_empty() && map.keys().all(|k| k.parse::<usize>().is_ok()) =>
        {
            let mut items: Vec<(usize, &Value)> = map
                .iter()
                .filter_map(|(k, v)| Some((k.parse().ok()?, v)))
                .collect();
            items.sort_by_key(|(i, _)| *i);
            items.into_iter().map(|(_, v)| v).collect()
        }
        _ => Vec::new(),
    }
}

/// A properties map, nested maps joined with `.`
/// (`{security: {protocol: SSL}}` is `security.protocol=SSL`).
pub(super) fn flatten(value: Option<&Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(value) = value {
        flatten_into(value, "", &mut out);
    }
    out
}

fn flatten_into(value: &Value, prefix: &str, out: &mut BTreeMap<String, String>) {
    match value {
        Value::Object(map) => {
            for (key, v) in map {
                let key = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_into(v, &key, out);
            }
        }
        Value::Array(items) => {
            let joined: Vec<String> = items.iter().filter_map(scalar).collect();
            if !prefix.is_empty() && !joined.is_empty() {
                out.insert(prefix.to_string(), joined.join(","));
            }
        }
        // Empty values stay: `ssl.endpoint.identification.algorithm: ""`
        // turns host name verification off and has to be noticed.
        Value::Null if !prefix.is_empty() => {
            out.insert(prefix.to_string(), String::new());
        }
        Value::String(text) if !prefix.is_empty() => {
            out.insert(prefix.to_string(), text.trim().to_string());
        }
        other => {
            if let (false, Some(text)) = (prefix.is_empty(), scalar(other)) {
                out.insert(prefix.to_string(), text);
            }
        }
    }
}
