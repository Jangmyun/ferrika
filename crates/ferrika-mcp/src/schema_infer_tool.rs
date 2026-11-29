//! `infer_schema`: a schema (JSON Schema, Avro or Protobuf) inferred from a
//! sample of a topic's JSON records, as `ferrika schema infer` writes it.
//! Registers nothing.
//!
//! The schema names the records' fields, so the tool is one of the record
//! tools: hidden and refused under `export: forbidden`, recorded under
//! `export: audited`. Enum values are record values: refused while the
//! policy enforces masking.

use serde_json::{json, Value};

use ferrika_core::codec::schema_infer::{InferFormat, InferOptions};
use ferrika_core::error::{KafkaError, KafkaResult};
use ferrika_core::kafka::context::ResolvedContext;
use ferrika_governance::policy::EffectivePolicy;
use ferrika_ops::schema_infer::{sample_topic, SampleRequest, SampleStart};

/// Records sampled by default, and at most over MCP.
const SAMPLE_DEFAULT: u64 = 200;
const SAMPLE_MAX: u64 = 5_000;

pub(super) fn definition() -> Value {
    json!({
        "name": "infer_schema",
        "description": "Infers a schema for a topic's JSON records (for topics without one): reads a sample (by default the newest records across the partitions, without a consumer group) and returns a JSON Schema (draft 2020-12), Avro or Protobuf (proto3) schema with a report: samples used, how often each field was present, places where values of different types met (written as unions) and notes. Registers nothing; use `ferrika schema infer --register` for that.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": { "type": "string" },
                "format": { "type": "string", "enum": ["json-schema", "avro", "protobuf"], "default": "json-schema" },
                "max_records": { "type": "integer", "minimum": 1, "maximum": SAMPLE_MAX, "default": SAMPLE_DEFAULT },
                "from": { "type": "string", "enum": ["latest", "earliest"], "default": "latest", "description": "Sample the newest or the oldest records" },
                "from_timestamp": { "type": ["string", "integer"], "description": "Sample from the first records at or after this time instead: epoch ms, YYYY-MM-DD[ HH:MM[:SS]] (UTC) or a time ago (30m, 2h)" },
                "partition": { "type": "integer", "minimum": 0, "description": "Only this partition" },
                "key": { "type": "boolean", "default": false, "description": "Infer the record keys' schema instead of the values'" },
                "required_ratio": { "type": "number", "minimum": 0, "maximum": 1, "default": 1, "description": "A field is required when present in at least this share of the records" },
                "enums": { "type": "boolean", "default": false, "description": "Strings with few distinct values as enums (puts record values in the schema; refused while the policy enforces masking)" },
                "logical_types": { "type": "boolean", "default": false, "description": "Avro timestamp-millis / uuid, Protobuf google.protobuf.Timestamp" },
                "namespace": { "type": "string", "description": "Avro namespace or Protobuf package" }
            },
            "required": ["topic"]
        },
        "annotations": { "readOnlyHint": true, "openWorldHint": false }
    })
}

/// The sample and the options from the tool arguments.
fn request(args: &Value, now_ms: i64) -> KafkaResult<(SampleRequest, InferFormat, InferOptions)> {
    let topic = args
        .get("topic")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| KafkaError::config("'topic' is required"))?;
    let format = match args.get("format").and_then(Value::as_str) {
        Some(text) => text.parse::<InferFormat>().map_err(KafkaError::config)?,
        None => InferFormat::JsonSchema,
    };
    let start = match args.get("from_timestamp") {
        Some(Value::Number(n)) => SampleStart::Timestamp(
            n.as_i64()
                .ok_or_else(|| KafkaError::config("'from_timestamp' is not a time"))?,
        ),
        Some(Value::String(text)) => SampleStart::Timestamp(
            ferrika_core::model::time::parse_time_ms_in(text.trim(), now_ms, 0).ok_or_else(
                || KafkaError::config(format!("'from_timestamp' is not a time: {text}")),
            )?,
        ),
        _ => match args.get("from").and_then(Value::as_str) {
            None | Some("latest") => SampleStart::Latest,
            Some("earliest") => SampleStart::Beginning,
            Some(other) => {
                return Err(KafkaError::config(format!(
                    "'from' must be latest or earliest, not '{other}'"
                )))
            }
        },
    };
    let required_ratio = args
        .get("required_ratio")
        .and_then(Value::as_f64)
        .unwrap_or(1.0);
    if !(0.0..=1.0).contains(&required_ratio) {
        return Err(KafkaError::config(
            "'required_ratio' must be between 0 and 1",
        ));
    }
    let flag = |name: &str| args.get(name).and_then(Value::as_bool).unwrap_or(false);
    let sample = SampleRequest {
        topic: topic.to_string(),
        partition: args
            .get("partition")
            .and_then(Value::as_i64)
            .and_then(|p| i32::try_from(p).ok()),
        start,
        max_records: args
            .get("max_records")
            .and_then(Value::as_u64)
            .unwrap_or(SAMPLE_DEFAULT)
            .clamp(1, SAMPLE_MAX) as usize,
        keys: flag("key"),
    };
    let opts = InferOptions {
        required_ratio,
        enums: flag("enums"),
        logical_types: flag("logical_types"),
        name: topic.to_string(),
        namespace: args
            .get("namespace")
            .and_then(Value::as_str)
            .filter(|n| !n.is_empty())
            .map(str::to_string),
        ..InferOptions::default()
    };
    Ok((sample, format, opts))
}

/// Refuses enums while the policy enforces masking.
fn check_enums(opts: &InferOptions, masking_enforced: bool) -> KafkaResult<()> {
    if opts.enums && masking_enforced {
        return Err(KafkaError::Check(
            "PII masking is enforced, so 'enums' (record values in the schema) is not allowed"
                .into(),
        ));
    }
    Ok(())
}

pub(super) async fn infer_schema(
    context: &ResolvedContext,
    policy: &EffectivePolicy,
    args: &Value,
) -> KafkaResult<Value> {
    let (sample, format, opts) = request(args, ferrika_core::kafka::clock::now_ms())?;
    check_enums(&opts, policy.masking_enforced())?;
    let sampled = sample_topic(&context.config.clone(), &sample).await?;
    if sampled.stats.used == 0 {
        return Err(KafkaError::Check(format!(
            "No JSON {} among the {} record(s) read from '{}' ({} in Schema Registry wire format)",
            if sample.keys { "keys" } else { "values" },
            sampled.stats.read,
            sample.topic,
            sampled.stats.schema_encoded
        )));
    }
    let inferred = sampled
        .sampler
        .infer(format, &opts)
        .map_err(|e| KafkaError::Check(e.to_string()))?;
    Ok(json!({
        "topic": sample.topic,
        "key": sample.keys,
        "format": inferred.format,
        "schema_type": format.schema_type(),
        "schema": inferred.schema,
        "sample": sampled.stats,
        "partial": sampled.partial,
        "report": inferred.report,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arguments_are_read_with_defaults_and_limits() {
        let (sample, format, opts) = request(&json!({ "topic": "orders" }), 0).unwrap();
        assert_eq!(format, InferFormat::JsonSchema);
        assert_eq!(sample.start, SampleStart::Latest);
        assert_eq!(sample.max_records, SAMPLE_DEFAULT as usize);
        assert!(!sample.keys && !opts.enums);
        assert_eq!(opts.required_ratio, 1.0);
        assert_eq!(opts.name, "orders");

        let (sample, format, opts) = request(
            &json!({
                "topic": "orders", "format": "avro", "max_records": 1_000_000,
                "from": "earliest", "key": true, "required_ratio": 0.5,
                "namespace": "com.acme", "partition": 2
            }),
            0,
        )
        .unwrap();
        assert_eq!(format, InferFormat::Avro);
        assert_eq!(sample.start, SampleStart::Beginning);
        assert_eq!(sample.max_records, SAMPLE_MAX as usize);
        assert_eq!(sample.partition, Some(2));
        assert!(sample.keys);
        assert_eq!(opts.required_ratio, 0.5);
        assert_eq!(opts.namespace.as_deref(), Some("com.acme"));

        let now = 10_000_000;
        let (sample, _, _) =
            request(&json!({ "topic": "t", "from_timestamp": "1h" }), now).unwrap();
        assert_eq!(sample.start, SampleStart::Timestamp(now - 3_600_000));
        let (sample, _, _) = request(&json!({ "topic": "t", "from_timestamp": 42 }), now).unwrap();
        assert_eq!(sample.start, SampleStart::Timestamp(42));
    }

    #[test]
    fn bad_arguments_are_errors() {
        for args in [
            json!({}),
            json!({ "topic": "t", "format": "xml" }),
            json!({ "topic": "t", "from": "middle" }),
            json!({ "topic": "t", "required_ratio": 2 }),
            json!({ "topic": "t", "from_timestamp": "soon" }),
        ] {
            assert!(request(&args, 0).is_err(), "{args}");
        }
    }

    #[test]
    fn enums_are_refused_under_enforced_masking() {
        let (_, _, opts) = request(&json!({ "topic": "t", "enums": true }), 0).unwrap();
        assert!(check_enums(&opts, true).is_err());
        assert!(check_enums(&opts, false).is_ok());
        let (_, _, plain) = request(&json!({ "topic": "t" }), 0).unwrap();
        assert!(check_enums(&plain, true).is_ok());
    }

    #[tokio::test]
    async fn export_forbidden_hides_and_refuses_infer_schema() {
        use crate::protocol::tests::context;
        use crate::read_tools::{call_tool, peek_listed, tool_definitions};
        use ferrika_governance::test_policy::{self, MemoryLog};
        let g = context();
        let listed = |with: bool| {
            tool_definitions(with)
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "infer_schema")
        };
        assert!(listed(true));
        let forbidden = test_policy::export_forbidden();
        assert!(!listed(peek_listed(&forbidden, &g)));

        let log = MemoryLog::default();
        let call = json!({ "name": "infer_schema", "arguments": { "topic": "orders" } });
        let refused = call_tool(&call, &g, &forbidden, &log, None).await;
        assert_eq!(refused["isError"], true);
        let entries = log.entries.take();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].action, "policy.blocked");
        assert_eq!(entries[0].target, "export:mcp infer_schema orders");

        // Audited: recorded before reading; a bad format then fails
        // without connecting.
        let audited = test_policy::export_audited();
        let log = MemoryLog::default();
        let bad =
            json!({ "name": "infer_schema", "arguments": { "topic": "orders", "format": "xml" } });
        let result = call_tool(&bad, &g, &audited, &log, None).await;
        assert_eq!(result["isError"], true);
        assert_eq!(log.entries.borrow()[0].action, "record.export");
    }
}
