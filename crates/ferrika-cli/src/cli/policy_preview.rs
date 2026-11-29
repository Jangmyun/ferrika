//! `ferrika policy preview`: what a policy's `mask_rules` do to sample
//! records, before the policy is signed and installed.

use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use serde::Serialize;

use crate::cli::{output, GlobalOpts};
use crate::codec::pii::{self, MaskRules, MaskStrategy, RuleHit};
use crate::governance::policy;
use crate::kafka::consumer::{KafkaConsumerClient, StartOffset};
use crate::model::policy::{PolicyPayload, SignedPolicy, UnmaskRule};

#[derive(Args, Debug, Clone)]
pub struct PreviewArgs {
    /// Policy JSON, or a signed company.policy, whose mask_rules to try (the signature is not checked)
    pub file: PathBuf,
    /// Records to try: JSON Lines as `consume -f json` or `consume --save` writes them; any other line is a record value
    #[arg(long, required_unless_present = "topic", conflicts_with = "topic")]
    pub input: Option<PathBuf>,
    /// Read the first records of this topic instead (from the beginning)
    #[arg(short = 't', long)]
    pub topic: Option<String>,
    /// How many records to read from --topic
    #[arg(short = 'n', long, default_value_t = 20)]
    pub count: usize,
}

/// One record to try the rules on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SampleRecord {
    /// `line 3` or `p0@42`.
    pub source: String,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ShownHeader {
    pub name: String,
    pub value: String,
}

/// A record's fields as text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ShownRecord {
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: Vec<ShownHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PreviewHit {
    pub rule: String,
    /// `$.customer.email`, `key:$`, `header:x-card`.
    pub location: String,
    /// What the rule replaced; only when unmasked records may be shown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PreviewRecord {
    pub source: String,
    /// The record as it is; only when unmasked records may be shown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<ShownRecord>,
    /// Masked with the rules and the built-in detection.
    pub after: ShownRecord,
    pub hits: Vec<PreviewHit>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RuleCount {
    pub rule: String,
    pub hits: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PreviewReport {
    pub policy: String,
    pub format: u32,
    /// Whether raw values are shown.
    pub raw_values: bool,
    /// Records from a cluster without raw values: the candidate rules ran
    /// without their `keep` rules, on what this machine's masking shows.
    pub machine_masking: bool,
    pub records: Vec<PreviewRecord>,
    /// Hits per rule, in policy order.
    pub rule_counts: Vec<RuleCount>,
    pub never_fired: Vec<String>,
}

pub fn run(args: PreviewArgs, global: &GlobalOpts) -> anyhow::Result<()> {
    let payload = read_policy(&args.file)?;
    let rules = MaskRules::compile(&payload.rules.mask_rules)
        .map_err(|e| anyhow::anyhow!("{}: {e}", args.file.display()))?;
    let records = match (&args.input, &args.topic) {
        (Some(path), _) => read_input(path)?,
        (None, Some(topic)) => {
            tokio::runtime::Runtime::new()?.block_on(read_topic(global, topic, args.count))?
        }
        (None, None) => anyhow::bail!("give --input FILE or --topic TOPIC"),
    };
    // Raw values only where this machine's policy lets the user see
    // unmasked records anyway.
    let local = policy::current();
    let unmask = local.unmask();
    let raw = unmask == UnmaskRule::Allowed;
    // The candidate rules are not signed: on records read from a cluster
    // they must not show more than this machine's masking would.
    let floor = args.topic.is_some() && !raw;
    let report = preview(
        &args.file.display().to_string(),
        payload.format(),
        &rules,
        &records,
        raw,
        floor,
    );
    if global.wants_json(false) {
        output::print_json(&report)?;
        return Ok(());
    }
    for line in render(&report, unmask) {
        println!("{line}");
    }
    Ok(())
}

/// The payload of a signed policy file or a policy JSON, checked like
/// `policy sign` checks it.
fn read_policy(path: &Path) -> anyhow::Result<PolicyPayload> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("could not read {}: {e}", path.display()))?;
    let text = text.trim_start_matches('\u{feff}').trim();
    let payload = match serde_json::from_str::<SignedPolicy>(text) {
        Ok(signed) => signed.payload,
        Err(_) => text.to_string(),
    };
    policy::parse_payload(&payload).map_err(|e| anyhow::anyhow!("{}: {e}", path.display()))
}

/// Fields of a JSON Lines record as `consume -f json`, `consume --save` and
/// `dump` write them. A line that is an object with only these fields (and
/// at least one of the record fields) is a record; any other line is a
/// record value.
const RECORD_FIELDS: &[&str] = &[
    "topic",
    "partition",
    "offset",
    "timestamp_ms",
    "timestamp",
    "format_version",
    "key",
    "key_text",
    "key_base64",
    "payload",
    "payload_text",
    "payload_base64",
    "value",
    "headers",
    "headers_base64",
    "header_list",
    "decoded",
    "decoded_key",
];

pub(crate) fn parse_input_line(line: &str, number: usize) -> Option<SampleRecord> {
    if line.trim().is_empty() {
        return None;
    }
    let source = format!("line {number}");
    let record = serde_json::from_str::<serde_json::Value>(line)
        .ok()
        .and_then(|v| match v {
            serde_json::Value::Object(map) => Some(map),
            _ => None,
        })
        .filter(|map| {
            map.keys().all(|k| RECORD_FIELDS.contains(&k.as_str()))
                && [
                    "key",
                    "key_text",
                    "payload",
                    "payload_text",
                    "value",
                    "headers",
                ]
                .iter()
                .any(|k| map.contains_key(*k))
        });
    let Some(map) = record else {
        return Some(SampleRecord {
            source,
            key: None,
            value: Some(line.as_bytes().to_vec()),
            headers: Vec::new(),
        });
    };
    let text = |names: &[&str]| -> Option<Vec<u8>> {
        names.iter().find_map(|n| match map.get(*n) {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => Some(s.as_bytes().to_vec()),
            Some(other) => Some(other.to_string().into_bytes()),
        })
    };
    let base64 = |name: &str| {
        map.get(name)
            .and_then(serde_json::Value::as_str)
            .and_then(|b| crate::codec::base64::decode(b).ok())
    };
    let mut headers = Vec::new();
    for field in ["headers", "headers_base64"] {
        if let Some(serde_json::Value::Object(h)) = map.get(field) {
            for (name, value) in h {
                let bytes = match value {
                    serde_json::Value::String(s) if field == "headers_base64" => {
                        crate::codec::base64::decode(s).unwrap_or_default()
                    }
                    serde_json::Value::String(s) => s.as_bytes().to_vec(),
                    serde_json::Value::Null => continue,
                    other => other.to_string().into_bytes(),
                };
                headers.push((name.clone(), bytes));
            }
        }
    }
    Some(SampleRecord {
        source,
        key: text(&["key", "key_text"]).or_else(|| base64("key_base64")),
        value: text(&["payload", "payload_text", "value"]).or_else(|| base64("payload_base64")),
        headers,
    })
}

fn read_input(path: &Path) -> anyhow::Result<Vec<SampleRecord>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("could not read {}: {e}", path.display()))?;
    let text = text.trim_start_matches('\u{feff}');
    Ok(text
        .lines()
        .enumerate()
        .filter_map(|(i, line)| parse_input_line(line, i + 1))
        .collect())
}

async fn read_topic(
    global: &GlobalOpts,
    topic: &str,
    count: usize,
) -> anyhow::Result<Vec<SampleRecord>> {
    let consumer = KafkaConsumerClient::scanner(&global.to_kafka_config())?;
    consumer.assign_topic(topic, StartOffset::Beginning)?;
    let mut records = Vec::new();
    while records.len() < count {
        match tokio::time::timeout(Duration::from_secs(2), consumer.recv()).await {
            Ok(Ok(msg)) => records.push(SampleRecord {
                source: format!("p{}@{}", msg.partition, msg.offset),
                key: msg.key,
                value: msg.payload,
                headers: msg.headers,
            }),
            Ok(Err(e)) => return Err(e.into()),
            // Nothing more within the wait: the end of the topic.
            Err(_) => break,
        }
    }
    Ok(records)
}

fn as_text(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => text.to_string(),
        Err(_) => format!("[binary {} bytes]", bytes.len()),
    }
}

/// Masks each record with `rules` (and the built-in detection, as
/// `consume` does) and counts where each rule fired. With `floor` (records
/// from a cluster the user may not see unmasked) each record is first
/// masked with this process's installed rules, as `consume` shows it, and
/// `rules` (without their `keep` rules) apply to that: whatever an unsigned
/// file does (even a pattern rule that turns `kim@corp.com` into `kim at
/// corp.com`, which the built-in detection would no longer find), it only
/// sees what `consume` would show.
pub(crate) fn preview(
    file: &str,
    format: u32,
    rules: &MaskRules,
    records: &[SampleRecord],
    raw: bool,
    floor: bool,
) -> PreviewReport {
    let strategy = MaskStrategy::Partial;
    let stricter;
    let rules = if floor {
        stricter = rules.without_keep();
        &stricter
    } else {
        rules
    };
    // What `consume` shows of a key or value with floor; the raw bytes
    // otherwise.
    let shown = |bytes: &[u8]| -> Vec<u8> {
        if floor {
            pii::mask_bytes(bytes, strategy).into_bytes()
        } else {
            bytes.to_vec()
        }
    };
    let mut out = Vec::with_capacity(records.len());
    let mut counts: Vec<RuleCount> = rules
        .ids()
        .map(|id| RuleCount {
            rule: id.to_string(),
            hits: 0,
        })
        .collect();
    for record in records {
        let mut hits: Vec<(String, RuleHit)> = Vec::new();
        let key = record.key.as_deref().map(|k| {
            let (text, found) = pii::mask_bytes_with(&shown(k), strategy, rules);
            hits.extend(found.into_iter().map(|h| ("key:".to_string(), h)));
            text
        });
        let value = record.value.as_deref().map(|v| {
            let (text, found) = pii::mask_bytes_with(&shown(v), strategy, rules);
            hits.extend(found.into_iter().map(|h| (String::new(), h)));
            text
        });
        let headers = record
            .headers
            .iter()
            .map(|(name, v)| {
                let machine;
                let v = if floor {
                    machine = pii::mask_header_value(name, v, strategy);
                    machine.as_bytes()
                } else {
                    v.as_slice()
                };
                let (text, found) = pii::mask_header_value_with(name, v, strategy, rules);
                hits.extend(found.into_iter().map(|h| (String::new(), h)));
                ShownHeader {
                    name: name.clone(),
                    value: text,
                }
            })
            .collect();
        for (_, hit) in &hits {
            if let Some(count) = counts.iter_mut().find(|c| c.rule == hit.rule_id) {
                count.hits += 1;
            }
        }
        let before = raw.then(|| ShownRecord {
            key: record.key.as_deref().map(as_text),
            value: record.value.as_deref().map(as_text),
            headers: record
                .headers
                .iter()
                .map(|(name, v)| ShownHeader {
                    name: name.clone(),
                    value: as_text(v),
                })
                .collect(),
        });
        out.push(PreviewRecord {
            source: record.source.clone(),
            before,
            after: ShownRecord {
                key,
                value,
                headers,
            },
            hits: hits
                .into_iter()
                .map(|(prefix, hit)| PreviewHit {
                    rule: hit.rule_id,
                    location: format!("{prefix}{}", hit.location),
                    value: raw.then_some(hit.original),
                })
                .collect(),
        });
    }
    let never_fired = counts
        .iter()
        .filter(|c| c.hits == 0)
        .map(|c| c.rule.clone())
        .collect();
    PreviewReport {
        policy: file.to_string(),
        format,
        raw_values: raw,
        machine_masking: floor,
        records: out,
        rule_counts: counts,
        never_fired,
    }
}

/// The text output of `policy preview`.
pub(crate) fn render(report: &PreviewReport, unmask: UnmaskRule) -> Vec<String> {
    let mut lines = vec![format!(
        "Policy {}: {} mask rule{} (format {}; signature not checked)",
        report.policy,
        report.rule_counts.len(),
        if report.rule_counts.len() == 1 {
            ""
        } else {
            "s"
        },
        report.format
    )];
    lines.push(if report.raw_values {
        "Raw values: shown (this machine's policy allows unmasking)".to_string()
    } else {
        let rule = match unmask {
            UnmaskRule::Allowed => "allowed",
            UnmaskRule::WithReason => "with_reason",
            UnmaskRule::Forbidden => "forbidden",
        };
        format!("Raw values: hidden (this machine's policy: unmask {rule})")
    });
    if report.machine_masking {
        lines.push(
            "Records from the cluster: keep rules not tried, and this machine's masking applies too"
                .to_string(),
        );
    }
    for (i, record) in report.records.iter().enumerate() {
        lines.push(String::new());
        lines.push(format!("#{} {}", i + 1, record.source));
        let mut fields: Vec<(String, Option<&str>, &str)> = Vec::new();
        let before = record.before.as_ref();
        if let Some(key) = &record.after.key {
            let raw = before.and_then(|b| b.key.as_deref());
            fields.push(("key".to_string(), raw, key));
        }
        if let Some(value) = &record.after.value {
            let raw = before.and_then(|b| b.value.as_deref());
            fields.push(("value".to_string(), raw, value));
        }
        for (j, header) in record.after.headers.iter().enumerate() {
            let raw = before
                .and_then(|b| b.headers.get(j))
                .map(|h| h.value.as_str());
            fields.push((format!("header {}", header.name), raw, &header.value));
        }
        for (name, raw, masked) in fields {
            if let Some(raw) = raw {
                lines.push(format!("  {name} before: {raw}"));
                lines.push(format!("  {name} after:  {masked}"));
            } else {
                lines.push(format!("  {name}: {masked}"));
            }
        }
        let fired: Vec<String> = record
            .hits
            .iter()
            .map(|h| match &h.value {
                Some(v) => format!("{} {} = {v:?}", h.rule, h.location),
                None => format!("{} {}", h.rule, h.location),
            })
            .collect();
        lines.push(format!(
            "  fired: {}",
            if fired.is_empty() {
                "-".to_string()
            } else {
                fired.join("; ")
            }
        ));
    }
    lines.push(String::new());
    let n = report.records.len();
    lines.push(format!(
        "Rule hits ({n} record{}):",
        if n == 1 { "" } else { "s" }
    ));
    let width = report
        .rule_counts
        .iter()
        .map(|c| c.rule.chars().count())
        .max()
        .unwrap_or(0);
    for count in &report.rule_counts {
        lines.push(format!("  {:<width$}  {}", count.rule, count.hits));
    }
    lines.push(format!(
        "Never fired: {}",
        if report.never_fired.is_empty() {
            "-".to_string()
        } else {
            report.never_fired.join(", ")
        }
    ));
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLICY: &str = r#"{"issuer":"sec","rules":{"mask_rules":[
        {"id":"mail","field":"$.customer.email","action":"email_domain_only"},
        {"id":"card","field":"header:x-card","action":{"keep_last":4}},
        {"id":"order","pattern":"ORD-[0-9]{6}","action":"mask"},
        {"id":"unused","field":"$.nothing","action":"remove"}
    ]}}"#;

    fn records() -> Vec<SampleRecord> {
        let lines = [
            r#"{"topic":"t","partition":0,"offset":7,"key":"ORD-123456","payload":"{\"customer\":{\"email\":\"kim@corp.com\",\"phone\":\"010-1234-5678\"}}","headers":{"x-card":"4111111111111111"}}"#,
            "",
            "plain text with lee@corp.com",
        ];
        lines
            .iter()
            .enumerate()
            .filter_map(|(i, l)| parse_input_line(l, i + 1))
            .collect()
    }

    fn rules() -> MaskRules {
        let payload = policy::parse_payload(POLICY).unwrap();
        MaskRules::compile(&payload.rules.mask_rules).unwrap()
    }

    #[test]
    fn input_lines_are_records_or_values() {
        let parsed = records();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].source, "line 1");
        assert_eq!(parsed[0].key.as_deref(), Some(b"ORD-123456".as_slice()));
        assert_eq!(
            parsed[0].headers,
            vec![("x-card".to_string(), b"4111111111111111".to_vec())]
        );
        assert_eq!(parsed[1].source, "line 3");
        assert_eq!(parsed[1].key, None);
        // A business JSON document with other fields is a value.
        let doc = parse_input_line(r#"{"key":"k","customer":"x"}"#, 1).unwrap();
        assert_eq!(doc.key, None);
        assert_eq!(
            doc.value.as_deref(),
            Some(br#"{"key":"k","customer":"x"}"#.as_slice())
        );
        // `dump` records with base64 fields.
        let dump = parse_input_line(
            r#"{"topic":"t","partition":0,"offset":1,"key_text":"k","payload_base64":"aGk=","headers_base64":{"b":"/w=="}}"#,
            1,
        )
        .unwrap();
        assert_eq!(dump.key.as_deref(), Some(b"k".as_slice()));
        assert_eq!(dump.value.as_deref(), Some(b"hi".as_slice()));
        assert_eq!(dump.headers, vec![("b".to_string(), vec![0xff])]);
    }

    #[test]
    fn preview_with_raw_values_matches_the_golden_output() {
        let report = preview("policy.json", 3, &rules(), &records(), true, false);
        let text = render(&report, UnmaskRule::Allowed).join("\n");
        let expected = r#"Policy policy.json: 4 mask rules (format 3; signature not checked)
Raw values: shown (this machine's policy allows unmasking)

#1 line 1
  key before: ORD-123456
  key after:  ***-******
  value before: {"customer":{"email":"kim@corp.com","phone":"010-1234-5678"}}
  value after:  {"customer":{"email":"***@corp.com","phone":"010-****-5678"}}
  header x-card before: 4111111111111111
  header x-card after:  ************1111
  fired: order key:$ = "ORD-123456"; mail $.customer.email = "kim@corp.com"; card header:x-card = "4111111111111111"

#2 line 3
  value before: plain text with lee@corp.com
  value after:  plain text with l***e@corp.com
  fired: -

Rule hits (2 records):
  mail    1
  card    1
  order   1
  unused  0
Never fired: unused"#;
        assert_eq!(text, expected);
    }

    #[test]
    fn preview_without_raw_values_shows_hits_without_values() {
        let report = preview("policy.json", 3, &rules(), &records(), false, false);
        assert!(report.records.iter().all(|r| r.before.is_none()));
        assert!(report
            .records
            .iter()
            .flat_map(|r| &r.hits)
            .all(|h| h.value.is_none()));
        let text = render(&report, UnmaskRule::WithReason).join("\n");
        assert!(text.contains("Raw values: hidden (this machine's policy: unmask with_reason)"));
        assert!(text.contains("  fired: order key:$; mail $.customer.email; card header:x-card"));
        assert!(!text.contains("kim@corp.com"), "{text}");
        assert!(!text.contains("4111111111111111"), "{text}");
        let json = serde_json::to_value(&report).unwrap();
        assert!(json["records"][0].get("before").is_none());
        assert!(json["records"][0]["hits"][0].get("value").is_none());
        assert_eq!(json["never_fired"], serde_json::json!(["unused"]));
        assert_eq!(
            json["rule_counts"][0],
            serde_json::json!({"rule": "mail", "hits": 1})
        );
        assert!(!json.to_string().contains("kim@corp.com"));
    }

    #[test]
    fn a_cluster_preview_without_raw_values_cannot_unmask() {
        // An unsigned file that allowlists a field (or tries to) must not
        // show more of a topic than this machine's masking does.
        let payload = policy::parse_payload(
            r#"{"rules":{"mask_rules":[{"id":"open","field":"$.customer","action":"keep"},{"id":"hdr","field":"header:authorization","action":"keep"}]}}"#,
        )
        .unwrap();
        let rules = MaskRules::compile(&payload.rules.mask_rules).unwrap();
        let records = vec![SampleRecord {
            source: "p0@1".to_string(),
            key: None,
            value: Some(br#"{"customer":{"email":"kim@corp.com"}}"#.to_vec()),
            headers: vec![("authorization".to_string(), b"Bearer abcdefghijk".to_vec())],
        }];
        let open = preview("p.json", 3, &rules, &records, false, false);
        assert!(open.records[0]
            .after
            .value
            .as_deref()
            .unwrap()
            .contains("kim@corp.com"));
        let floored = preview("p.json", 3, &rules, &records, false, true);
        let after = &floored.records[0].after;
        assert!(!after.value.as_deref().unwrap().contains("kim@corp.com"));
        assert_eq!(after.headers[0].value, "****");
        assert!(floored.machine_masking);
        let text = render(&floored, UnmaskRule::Forbidden).join(
            "
",
        );
        assert!(text.contains("keep rules not tried"), "{text}");
        assert!(!text.contains("kim@corp.com"), "{text}");
    }

    #[test]
    fn a_cluster_preview_cannot_defeat_the_built_in_detection() {
        // A pattern rule that rewrites what the built-in detection looks
        // for (`@` to ` at `) would show an address `consume` masks; with
        // floor the file's rules only see what `consume` shows.
        let payload = policy::parse_payload(
            r#"{"rules":{"mask_rules":[{"id":"at","pattern":"@","action":{"replace":" at "}},{"id":"one","pattern":"1","action":{"replace":"1x"}}]}}"#,
        )
        .unwrap();
        let rules = MaskRules::compile(&payload.rules.mask_rules).unwrap();
        let records = vec![SampleRecord {
            source: "p0@1".to_string(),
            key: Some(b"kim@corp.com".to_vec()),
            value: Some(br#"{"mail":"kim@corp.com","card":"4111 1111 1111 1111"}"#.to_vec()),
            headers: vec![("x-mail".to_string(), b"kim@corp.com".to_vec())],
        }];
        let open = preview("p.json", 3, &rules, &records, false, false);
        let value = open.records[0].after.value.clone().unwrap();
        assert!(value.contains("kim at corp.com"), "{value}");
        let floored = preview("p.json", 3, &rules, &records, false, true);
        let json = serde_json::to_string(&floored).unwrap();
        assert!(!json.contains("kim"), "{json}");
        assert!(!json.contains("41x"), "{json}");
        assert!(floored.records[0].hits.iter().any(|h| h.rule == "at"));
    }

    #[test]
    fn a_signed_file_or_a_payload_is_read() {
        let dir = std::env::temp_dir().join(format!("ferrika-preview-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let payload_path = dir.join("policy.json");
        std::fs::write(&payload_path, POLICY).unwrap();
        assert_eq!(
            read_policy(&payload_path).unwrap().rules.mask_rules.len(),
            4
        );
        let (private, _) = policy::generate_keypair().unwrap();
        let payload = POLICY.trim();
        let signed = policy::sign(&private, payload).unwrap();
        let signed_path = dir.join("company.policy");
        std::fs::write(&signed_path, serde_json::to_string(&signed).unwrap()).unwrap();
        assert_eq!(read_policy(&signed_path).unwrap().format(), 3);
        let bad_path = dir.join("bad.json");
        std::fs::write(
            &bad_path,
            r#"{"rules":{"mask_rules":[{"id":"a","pattern":"(","action":"mask"}]}}"#,
        )
        .unwrap();
        let err = read_policy(&bad_path).unwrap_err().to_string();
        assert!(err.contains("regular expression"), "{err}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
