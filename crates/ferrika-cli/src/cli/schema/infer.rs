//! `ferrika schema infer`: a schema inferred from a topic's records, and
//! optionally registered.
//!
//! The sampled records are data, and the schema built from them names
//! their fields (and, with `--enums`, some of their values): `main` passes
//! the command through the export gate like `consume`, and under enforced
//! masking `--enums` is refused. `--register` is a `schema register` for
//! the write gate (unless `--dry-run`) and goes through the same register
//! path, after a compatibility check when the subject already exists.

use clap::Args;
use colored::Colorize;
use serde_json::json;

use crate::cli::{output, GlobalOpts, OutputFormat};
use crate::codec::schema_infer::{InferFormat, InferOptions, Inferred};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::schema::SchemaRegistryClient;
use crate::ops::schema_infer::{sample_topic, SampleRequest, SampleStart, SampleStats};

/// A share from 0 to 1, kept in hundredths of a percent so the arguments
/// stay comparable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ratio(u32);

impl Ratio {
    fn value(self) -> f64 {
        f64::from(self.0) / 10_000.0
    }
}

fn parse_ratio(text: &str) -> Result<Ratio, String> {
    let value: f64 = text
        .trim()
        .parse()
        .map_err(|_| format!("'{text}' is not a number"))?;
    if !(0.0..=1.0).contains(&value) {
        return Err(format!("{value} is not between 0 and 1"));
    }
    Ok(Ratio((value * 10_000.0).round() as u32))
}

fn parse_format(text: &str) -> Result<InferFormat, String> {
    text.parse()
}

/// `ferrika schema infer` arguments.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct InferArgs {
    /// Topic to sample
    pub topic: String,
    /// Records to sample (the newest, spread over the partitions, unless
    /// --from-beginning or --from-timestamp)
    #[arg(short = 'n', long, default_value_t = 500)]
    pub max_messages: usize,
    /// Schema to write: json-schema, avro or protobuf
    #[arg(long = "format", value_name = "FORMAT", default_value = "json-schema", value_parser = parse_format)]
    pub schema_format: InferFormat,
    /// A field is required when present in at least this share of the
    /// records (0 to 1; 1: in every one)
    #[arg(long, value_name = "RATIO", default_value = "1.0", value_parser = parse_ratio)]
    pub required_ratio: Ratio,
    /// Write strings with few distinct values as enums (JSON Schema, Avro).
    /// Puts record values in the schema: refused while the company policy
    /// enforces masking
    #[arg(long)]
    pub enums: bool,
    /// Most distinct values an enum may have
    #[arg(long, value_name = "N", default_value_t = 10, requires = "enums")]
    pub max_enum_values: usize,
    /// JSON Schema: refuse properties that were not seen
    /// (`additionalProperties: false`)
    #[arg(long)]
    pub no_additional_properties: bool,
    /// Avro timestamp-millis for epoch-millisecond integers and uuid for
    /// UUID strings; Protobuf google.protobuf.Timestamp for date-times
    #[arg(long)]
    pub logical_types: bool,
    /// Name of the record or message (default: from the topic)
    #[arg(long)]
    pub name: Option<String>,
    /// Avro namespace or Protobuf package
    #[arg(long)]
    pub namespace: Option<String>,
    /// Infer the record keys' schema instead of the values'
    #[arg(long)]
    pub key: bool,
    /// Only this partition
    #[arg(short, long)]
    pub partition: Option<i32>,
    /// Sample the oldest records instead of the newest
    #[arg(long, conflicts_with = "from_timestamp")]
    pub from_beginning: bool,
    /// Sample from the first records at or after this time: epoch ms,
    /// YYYY-MM-DD[ HH:MM[:SS]] (UTC) or a time ago (30m, 2h, 1d)
    #[arg(long, value_name = "TIME")]
    pub from_timestamp: Option<String>,
    /// Write the schema to this file instead of stdout
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<String>,
    /// Fail when values of different types met at one place (written as a
    /// union otherwise)
    #[arg(long)]
    pub fail_on_conflict: bool,
    /// Register the schema under this subject (e.g. orders-value), after a
    /// compatibility check when the subject exists; asks first unless --yes
    #[arg(long, value_name = "SUBJECT")]
    pub register: Option<String>,
    /// With --register: check compatibility, register nothing
    #[arg(long, requires = "register")]
    pub dry_run: bool,
    /// With --register: do not ask
    #[arg(short = 'y', long, requires = "register")]
    pub yes: bool,
    /// Schema Registry URL for --register (defaults to the profile's, else
    /// http://localhost:8081)
    #[arg(short = 'S', long)]
    pub registry_url: Option<String>,
}

impl InferArgs {
    /// The write the policy gate checks: registering, unless a dry run.
    pub fn write_action(&self) -> Option<&'static str> {
        (self.register.is_some() && !self.dry_run).then_some("schema register")
    }

    /// The subject a register writes to, for the audit entry.
    pub fn write_target(&self) -> String {
        self.register.clone().unwrap_or_default()
    }

    fn start(&self, now_ms: i64) -> KafkaResult<SampleStart> {
        if self.from_beginning {
            return Ok(SampleStart::Beginning);
        }
        match &self.from_timestamp {
            None => Ok(SampleStart::Latest),
            Some(text) => crate::model::time::parse_time_ms_in(text.trim(), now_ms, 0)
                .map(SampleStart::Timestamp)
                .ok_or_else(|| {
                    KafkaError::config(format!("--from-timestamp: '{text}' is not a time"))
                }),
        }
    }

    fn options(&self) -> InferOptions {
        InferOptions {
            required_ratio: self.required_ratio.value(),
            enums: self.enums,
            max_enum_values: self.max_enum_values,
            additional_properties: !self.no_additional_properties,
            logical_types: self.logical_types,
            name: self.name.clone().unwrap_or_else(|| self.topic.clone()),
            namespace: self.namespace.clone(),
        }
    }
}

/// Refuses `--enums` while the policy enforces masking: enum values are
/// record values written into a schema that leaves the app.
fn check_enums_allowed(
    args: &InferArgs,
    masking_enforced: bool,
    label: &str,
) -> Result<(), String> {
    if args.enums && masking_enforced {
        return Err(format!(
            "Refused by {label}: PII masking is enforced, so --enums (record values in the \
             schema) is not allowed. Run without --enums."
        ));
    }
    Ok(())
}

pub async fn run(args: InferArgs, global: &GlobalOpts) -> KafkaResult<()> {
    let policy = crate::governance::policy::current();
    if let Err(reason) = check_enums_allowed(&args, policy.masking_enforced(), &policy.label()) {
        let profile = global
            .resolved_profile_name()
            .unwrap_or_else(|| global.resolved_bootstrap_servers());
        crate::governance::policy::record_blocked("cli", &profile, "schema infer --enums", &reason);
        return Err(KafkaError::Check(reason));
    }
    let request = SampleRequest {
        topic: args.topic.clone(),
        partition: args.partition,
        start: args.start(crate::kafka::clock::now_ms())?,
        max_records: args.max_messages,
        keys: args.key,
    };
    let json_out = global.format == OutputFormat::Json;
    let sample = sample_topic(&global.to_kafka_config(), &request).await?;
    if let Some(warning) = &sample.partial {
        eprintln!("{} {warning}", "!".yellow());
    }
    let what = if args.key { "keys" } else { "values" };
    if sample.stats.used == 0 {
        return Err(KafkaError::Check(format!(
            "No JSON {what} among the {} record(s) read from '{}'{}",
            sample.stats.read,
            args.topic,
            encoded_hint(&sample.stats)
        )));
    }
    let inferred = sample
        .sampler
        .infer(args.schema_format, &args.options())
        .map_err(|e| KafkaError::Check(e.to_string()))?;

    if let Some(path) = &args.output {
        std::fs::write(path, ensure_newline(&inferred.schema))
            .map_err(|e| KafkaError::File(format!("Cannot write '{path}': {e}")))?;
    }
    if !json_out {
        if args.output.is_none() {
            print!("{}", ensure_newline(&inferred.schema));
        }
        print_report(&args, &sample.stats, &inferred, what);
    }
    let conflicts = inferred.report.conflicts.len();
    if args.fail_on_conflict && conflicts > 0 {
        if json_out {
            print_json(&args, &sample.stats, &inferred, None)?;
        }
        return Err(KafkaError::Check(format!(
            "{conflicts} place(s) hold values of different types (--fail-on-conflict)"
        )));
    }
    let registered = match &args.register {
        Some(subject) => Some(register(&args, subject, &inferred, global).await?),
        None => None,
    };
    if json_out {
        print_json(&args, &sample.stats, &inferred, registered)?;
    }
    Ok(())
}

fn ensure_newline(text: &str) -> String {
    if text.ends_with('\n') {
        text.to_string()
    } else {
        format!("{text}\n")
    }
}

fn encoded_hint(stats: &SampleStats) -> String {
    if stats.schema_encoded == 0 {
        return String::new();
    }
    let ids: Vec<String> = stats.schema_ids.iter().map(u32::to_string).collect();
    format!(
        "; {} are Schema Registry wire format (schema id {}): the topic already has a schema, \
         see `ferrika schema get <id>`",
        stats.schema_encoded,
        ids.join(", ")
    )
}

/// The report, on stderr: what was read, the fields, conflicts and notes.
fn print_report(args: &InferArgs, stats: &SampleStats, inferred: &Inferred, what: &str) {
    let dim = |text: String| eprintln!("{}", text.bright_black());
    dim(format!(
        "Inferred {} from {} {what} of '{}' ({} record(s) read{}{}).",
        inferred.format,
        stats.used,
        args.topic,
        stats.read,
        if stats.empty > 0 {
            format!(", {} without a {}", stats.empty, &what[..what.len() - 1])
        } else {
            String::new()
        },
        if stats.not_json > 0 {
            format!(", {} not JSON", stats.not_json)
        } else {
            String::new()
        },
    ));
    if stats.schema_encoded > 0 {
        eprintln!(
            "{} {}",
            "!".yellow(),
            encoded_hint(stats).trim_start_matches("; ")
        );
    }
    if let Some(path) = &args.output {
        dim(format!("Schema written to {path}."));
    }
    let optional: Vec<String> = inferred
        .report
        .fields
        .iter()
        .filter(|f| !f.required)
        .map(|f| format!("{} ({:.0}%)", f.path, f.ratio * 100.0))
        .collect();
    if !optional.is_empty() {
        dim(format!(
            "Optional ({} field(s) below the required ratio): {}",
            optional.len(),
            optional.join(", ")
        ));
    }
    for conflict in &inferred.report.conflicts {
        let types: Vec<String> = conflict
            .types
            .iter()
            .map(|(t, n)| format!("{t} x{n}"))
            .collect();
        eprintln!(
            "{} {}: values of different types ({}), written as a union",
            "!".yellow(),
            conflict.path,
            types.join(", ")
        );
    }
    for note in &inferred.report.notes {
        dim(format!("note: {note}"));
    }
}

/// What `--register` did.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct Registration {
    subject: String,
    /// `new` (no subject yet), `compatible`.
    check: &'static str,
    dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u32>,
}

fn print_json(
    args: &InferArgs,
    stats: &SampleStats,
    inferred: &Inferred,
    registered: Option<Registration>,
) -> KafkaResult<()> {
    output::print_json(&json!({
        "topic": args.topic,
        "key": args.key,
        "format": inferred.format,
        "schema_type": inferred.format.schema_type(),
        "schema": inferred.schema,
        "output": args.output,
        "sample": stats,
        "report": inferred.report,
        "registered": registered,
    }))
}

/// Whether the registry error says the subject does not exist.
fn is_not_found(error: &KafkaError) -> bool {
    error.to_string().contains("returned 404")
}

/// Registers the schema: checks compatibility when the subject exists,
/// asks unless `--yes`, then uses the `schema register` path (history and
/// audit).
async fn register(
    args: &InferArgs,
    subject: &str,
    inferred: &Inferred,
    global: &GlobalOpts,
) -> KafkaResult<Registration> {
    let url = crate::cli::schema::registry(args.registry_url.clone(), global);
    let client = SchemaRegistryClient::new(&url).with_timeout(global.http_timeout());
    let schema_type = inferred.format.schema_type();
    let exists = match client.list_versions(subject).await {
        Ok(versions) => !versions.is_empty(),
        Err(e) if is_not_found(&e) => false,
        Err(e) => return Err(e),
    };
    let check = if exists {
        let compatible = match client
            .check_compatibility(subject, &inferred.schema, schema_type, &[], true)
            .await
        {
            Ok(compatible) => compatible,
            // A registry without the all-versions endpoint: the latest.
            Err(e)
                if ["returned 404", "returned 405"]
                    .iter()
                    .any(|code| e.to_string().contains(code)) =>
            {
                client
                    .check_compatibility(subject, &inferred.schema, schema_type, &[], false)
                    .await?
            }
            Err(e) => return Err(e),
        };
        if !compatible {
            return Err(KafkaError::Check(format!(
                "The inferred schema is not compatible with '{subject}' under its compatibility \
                 level; nothing registered. Compare with `ferrika schema check {subject} -f FILE` \
                 (write the schema with -o FILE)"
            )));
        }
        "compatible"
    } else {
        "new"
    };
    let json_out = global.format == OutputFormat::Json;
    let mut registration = Registration {
        subject: subject.to_string(),
        check,
        dry_run: args.dry_run,
        id: None,
    };
    let verdict = if exists {
        "compatible with the registered versions"
    } else {
        "a new subject"
    };
    if args.dry_run {
        if !json_out {
            eprintln!(
                "{} Dry run: '{}' is {verdict}; would register it as {schema_type}. Nothing registered.",
                "✔".green().bold(),
                subject.cyan()
            );
        }
        return Ok(registration);
    }
    if !args.yes {
        crate::cli::offset::confirm(
            &format!(
                "Register the inferred {schema_type} schema under '{}' ({verdict})? [y/N]: ",
                subject.cyan()
            ),
            "Aborted: nothing registered.",
        )?;
    }
    let id = crate::cli::schema::register_text(
        subject,
        &inferred.schema,
        schema_type,
        &[],
        &url,
        global,
    )
    .await?;
    if !json_out {
        eprintln!(
            "{} Registered under '{}' with schema id {id}.",
            "✔".green().bold(),
            subject.cyan()
        );
    }
    registration.id = Some(id);
    Ok(registration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        args: InferArgs,
    }

    fn parse(args: &[&str]) -> Result<InferArgs, clap::Error> {
        TestCli::try_parse_from(std::iter::once("t").chain(args.iter().copied())).map(|c| c.args)
    }

    #[test]
    fn defaults_and_options_parse() {
        let a = parse(&["orders"]).unwrap();
        assert_eq!(a.max_messages, 500);
        assert_eq!(a.schema_format, InferFormat::JsonSchema);
        assert_eq!(a.required_ratio, Ratio(10_000));
        assert_eq!(a.start(0).unwrap(), SampleStart::Latest);
        assert_eq!(a.write_action(), None);
        let o = a.options();
        assert_eq!(o.name, "orders");
        assert!(o.additional_properties && !o.enums && !o.logical_types);

        let a = parse(&[
            "orders",
            "-n",
            "50",
            "--format",
            "avro",
            "--required-ratio",
            "0.95",
            "--enums",
            "--max-enum-values",
            "5",
            "--from-beginning",
            "--namespace",
            "com.acme",
            "-o",
            "x.avsc",
        ])
        .unwrap();
        assert_eq!(a.schema_format, InferFormat::Avro);
        assert!((a.options().required_ratio - 0.95).abs() < 1e-9);
        assert_eq!(a.options().max_enum_values, 5);
        assert_eq!(a.start(0).unwrap(), SampleStart::Beginning);
        assert_eq!(a.options().namespace.as_deref(), Some("com.acme"));
    }

    #[test]
    fn bad_values_and_combinations_are_refused() {
        assert!(parse(&["t", "--required-ratio", "1.5"]).is_err());
        assert!(parse(&["t", "--required-ratio", "x"]).is_err());
        assert!(parse(&["t", "--format", "xml"]).is_err());
        assert!(
            parse(&["t", "--dry-run"]).is_err(),
            "--dry-run needs --register"
        );
        assert!(parse(&["t", "--yes"]).is_err());
        assert!(parse(&["t", "--from-beginning", "--from-timestamp", "1h"]).is_err());
        assert!(parse(&["t", "--max-enum-values", "3"]).is_err());
    }

    #[test]
    fn from_timestamp_takes_times_and_ages() {
        let now = 1_700_000_000_000;
        let a = parse(&["t", "--from-timestamp", "2h"]).unwrap();
        assert_eq!(
            a.start(now).unwrap(),
            SampleStart::Timestamp(now - 7_200_000)
        );
        let a = parse(&["t", "--from-timestamp", "1690000000000"]).unwrap();
        assert_eq!(
            a.start(now).unwrap(),
            SampleStart::Timestamp(1_690_000_000_000)
        );
        let a = parse(&["t", "--from-timestamp", "soon"]).unwrap();
        assert!(a.start(now).is_err());
    }

    #[test]
    fn register_is_a_write_unless_a_dry_run() {
        let a = parse(&["t", "--register", "t-value"]).unwrap();
        assert_eq!(a.write_action(), Some("schema register"));
        assert_eq!(a.write_target(), "t-value");
        let a = parse(&["t", "--register", "t-value", "--dry-run"]).unwrap();
        assert_eq!(a.write_action(), None);
    }

    #[test]
    fn enums_are_refused_under_enforced_masking() {
        let a = parse(&["t", "--enums"]).unwrap();
        let refusal = check_enums_allowed(&a, true, "policy").unwrap_err();
        assert!(refusal.contains("masking is enforced"), "{refusal}");
        assert!(check_enums_allowed(&a, false, "policy").is_ok());
        let plain = parse(&["t"]).unwrap();
        assert!(check_enums_allowed(&plain, true, "policy").is_ok());
    }

    #[test]
    fn wire_format_values_point_at_the_existing_schema() {
        let stats = SampleStats {
            read: 3,
            schema_encoded: 3,
            schema_ids: vec![4, 7],
            ..SampleStats::default()
        };
        let hint = encoded_hint(&stats);
        assert!(hint.contains("schema id 4, 7"), "{hint}");
        assert_eq!(encoded_hint(&SampleStats::default()), "");
    }

    #[test]
    fn missing_subjects_are_recognised() {
        assert!(is_not_found(&KafkaError::schema(
            "Schema Registry returned 404: Subject not found"
        )));
        assert!(!is_not_found(&KafkaError::schema(
            "Schema Registry returned 500: boom"
        )));
    }
}
