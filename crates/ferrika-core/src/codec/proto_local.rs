//! Protobuf decoding without a Schema Registry: message types come from
//! local `.proto` files (with their imports) and compiled descriptor sets
//! (`protoc --include_imports --descriptor_set_out`), and topic rules say
//! which message type a record's key and value are.
//!
//! No I/O here: [`LocalProtobuf::load`] reads files through the function it
//! is given (`crate::files::read_with_canonical_path` for real files).

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::codec::proto_schema::{MessageId, ProtoSchema};
use crate::codec::schema::{DecodeError, DecodedPayload};
use crate::error::{KafkaError, KafkaResult};

/// Where Protobuf message types come from and which topics use them; the
/// `protobuf` section of a cluster profile.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtobufDecoding {
    /// `.proto` files to load. Their imports are looked up in
    /// `include_paths`, then next to the importing file.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proto_files: Vec<String>,
    /// Directories imports are relative to, like `protoc -I`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include_paths: Vec<String>,
    /// Compiled `FileDescriptorSet` files (binary).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub descriptor_sets: Vec<String>,
    /// Which message type each topic's keys and values are; the first rule
    /// that matches a topic and names a type for the key (or value) wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub topics: Vec<ProtoTopicRule>,
}

impl ProtobufDecoding {
    /// Whether nothing is configured.
    pub fn is_empty(&self) -> bool {
        self.proto_files.is_empty()
            && self.include_paths.is_empty()
            && self.descriptor_sets.is_empty()
            && self.topics.is_empty()
    }

    /// Whether there is nothing to load or decode with: no files, descriptor
    /// sets or topic rules (include paths alone, a step while setting it up).
    pub fn loads_nothing(&self) -> bool {
        self.proto_files.is_empty() && self.descriptor_sets.is_empty() && self.topics.is_empty()
    }
}

/// The message types of the topics a pattern matches.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtoTopicRule {
    /// A topic name, a glob (`orders.*`, `?` for one character) or a regular
    /// expression between slashes (`/orders-v[0-9]+/`) that must match the
    /// whole name.
    pub topic: String,
    /// Message type of the keys (full name such as `shop.v1.OrderKey`, or a
    /// unique short name); keys are not decoded with this rule when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_type: Option<String>,
    /// Message type of the values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<String>,
    /// Bytes to drop from the front of each key and value before decoding
    /// (a custom envelope or magic prefix).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skip_bytes: usize,
    /// The Confluent wire-format header after `skip_bytes`.
    #[serde(default, skip_serializing_if = "WireHeader::is_auto")]
    pub wire_header: WireHeader,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

/// Whether records carry a Confluent wire-format header (magic byte 0, a
/// 4-byte schema id and the Protobuf message-index list) before the message.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireHeader {
    /// Strip the header when there is one. Safe: a Protobuf message never
    /// starts with a 0 byte (field number 0 does not exist).
    #[default]
    Auto,
    /// Every record has one; a record without it is not decoded.
    Confluent,
    /// Never strip anything.
    None,
}

impl WireHeader {
    fn is_auto(&self) -> bool {
        *self == Self::Auto
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Confluent => "confluent",
            Self::None => "none",
        }
    }
}

impl std::fmt::Display for WireHeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for WireHeader {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "confluent" => Ok(Self::Confluent),
            "none" => Ok(Self::None),
            other => Err(format!(
                "unknown wire header mode '{other}' (auto, confluent or none)"
            )),
        }
    }
}

/// Which part of a record is decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordPart {
    Key,
    Value,
}

/// How a topic rule names topics.
#[derive(Debug, Clone)]
enum TopicPattern {
    Exact(String),
    Glob(Vec<char>),
    Regex(regex::Regex),
}

impl TopicPattern {
    fn parse(text: &str) -> KafkaResult<Self> {
        let text = text.trim();
        if text.is_empty() {
            return Err(config_err("a topic rule has an empty topic pattern"));
        }
        if let Some(inner) = text
            .strip_prefix('/')
            .and_then(|t| t.strip_suffix('/'))
            .filter(|_| text.len() >= 2)
        {
            return regex::Regex::new(&format!("^(?:{inner})$"))
                .map(Self::Regex)
                .map_err(|e| config_err(format!("topic pattern {text}: {e}")));
        }
        if text.contains(['*', '?']) {
            return Ok(Self::Glob(text.chars().collect()));
        }
        Ok(Self::Exact(text.to_string()))
    }

    fn matches(&self, topic: &str) -> bool {
        match self {
            Self::Exact(name) => name == topic,
            Self::Glob(pattern) => glob_match(pattern, topic),
            Self::Regex(re) => re.is_match(topic),
        }
    }
}

/// `*` matches any run of characters, `?` one; case-sensitive, as topic
/// names are.
fn glob_match(pattern: &[char], text: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star, mut mark) = (None, 0);
    while ti < t.len() {
        if pi < pattern.len() && (pattern[pi] == '?' || pattern[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pattern.len() && pattern[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    pattern[pi..].iter().all(|c| *c == '*')
}

fn config_err(msg: impl std::fmt::Display) -> KafkaError {
    KafkaError::config(format!("Protobuf decoding: {msg}"))
}

#[derive(Debug, Clone)]
struct Rule {
    pattern: TopicPattern,
    key: Option<Target>,
    value: Option<Target>,
    skip_bytes: usize,
    wire_header: WireHeader,
}

/// The message type a rule names for keys or values.
#[derive(Debug, Clone)]
struct Target {
    /// As the rule writes it.
    name: String,
    /// `None` when the files did not load ([`LocalProtobuf::unavailable`]).
    id: Option<MessageId>,
}

impl Rule {
    /// The message bytes of `bytes`: past `skip_bytes` and the wire header.
    fn body<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], String> {
        let bytes = bytes.get(self.skip_bytes..).ok_or_else(|| {
            format!(
                "{} byte(s), shorter than skip_bytes {}",
                bytes.len(),
                self.skip_bytes
            )
        })?;
        let has_header = bytes.len() >= 5 && bytes[0] == 0;
        match (self.wire_header, has_header) {
            (WireHeader::None, _) | (WireHeader::Auto, false) => Ok(bytes),
            (WireHeader::Confluent, false) => Err("no Confluent wire-format header".to_string()),
            (_, true) => crate::codec::protobuf::skip_message_indexes(&bytes[5..])
                .map_err(|e| format!("bad message-index list: {e}")),
        }
    }
}

/// Reads a file: its canonical path (to notice a file reached twice) and
/// its bytes. An `ErrorKind::NotFound` error means "try the next include
/// path" for imports.
pub type ReadFile<'a> = dyn FnMut(&Path) -> std::io::Result<(PathBuf, Vec<u8>)> + 'a;

/// At most this many `.proto` files are loaded through imports.
const MAX_FILES: usize = 2_000;

/// Message types from local files and the topic rules that use them.
#[derive(Debug, Clone)]
pub struct LocalProtobuf {
    schema: ProtoSchema,
    rules: Vec<Rule>,
    /// Why the files did not load ([`Self::unavailable`]).
    failed: Option<String>,
}

impl LocalProtobuf {
    /// Loads the files of `config` with `read` and checks every rule: its
    /// pattern must parse and its message types must exist.
    pub fn load(config: &ProtobufDecoding, read: &mut ReadFile<'_>) -> KafkaResult<Self> {
        let schema = load_schema(config, read)?;
        let mut rules = Vec::new();
        for rule in &config.topics {
            if rule.key_type.is_none() && rule.value_type.is_none() {
                return Err(config_err(format!(
                    "the rule for topic {} names no key or value type",
                    rule.topic
                )));
            }
            let id = |name: &Option<String>| -> KafkaResult<Option<Target>> {
                name.as_deref()
                    .map(|n| {
                        schema
                            .message_id(n)
                            .map(|id| Target {
                                name: n.to_string(),
                                id: Some(id),
                            })
                            .map_err(|e| config_err(format!("topic {}: {e}", rule.topic)))
                    })
                    .transpose()
            };
            rules.push(Rule {
                pattern: TopicPattern::parse(&rule.topic)?,
                key: id(&rule.key_type)?,
                value: id(&rule.value_type)?,
                skip_bytes: rule.skip_bytes,
                wire_header: rule.wire_header,
            });
        }
        Ok(Self {
            schema,
            rules,
            failed: None,
        })
    }

    /// [`Self::load`], or when that fails, the topic rules of `config`
    /// without types: the records of the topics they match are shown
    /// undecoded with the error in the label, and other topics are left to
    /// the other decoders. The error is returned too, to warn about once.
    pub fn load_or_unavailable(
        config: &ProtobufDecoding,
        read: &mut ReadFile<'_>,
    ) -> (Self, Option<KafkaError>) {
        match Self::load(config, read) {
            Ok(local) => (local, None),
            Err(e) => (Self::unavailable(config, &e.to_string()), Some(e)),
        }
    }

    /// The topic rules of `config` (those whose pattern parses), with no
    /// message types because the files did not load (`error`).
    pub fn unavailable(config: &ProtobufDecoding, error: &str) -> Self {
        let target = |name: &Option<String>| {
            name.as_ref().map(|n| Target {
                name: n.clone(),
                id: None,
            })
        };
        let rules = config
            .topics
            .iter()
            .filter_map(|rule| {
                Some(Rule {
                    pattern: TopicPattern::parse(&rule.topic).ok()?,
                    key: target(&rule.key_type),
                    value: target(&rule.value_type),
                    skip_bytes: rule.skip_bytes,
                    wire_header: rule.wire_header,
                })
            })
            .collect();
        Self {
            schema: ProtoSchema::default(),
            rules,
            failed: Some(error.to_string()),
        }
    }

    /// Why the files did not load, for a [`Self::unavailable`] one.
    pub fn load_error(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    /// The full name of the message type `topic`'s `part` is decoded as, if
    /// a rule names one (as the rule writes it when the files did not load).
    pub fn message_type(&self, topic: &str, part: RecordPart) -> Option<&str> {
        self.rule_for(topic, part)
            .map(|(_, target)| match target.id {
                Some(id) => self.schema.message_full_name(id),
                None => target.name.as_str(),
            })
    }

    fn rule_for(&self, topic: &str, part: RecordPart) -> Option<(&Rule, &Target)> {
        self.rules.iter().find_map(|rule| {
            let target = match part {
                RecordPart::Key => rule.key.as_ref(),
                RecordPart::Value => rule.value.as_ref(),
            }?;
            rule.pattern.matches(topic).then_some((rule, target))
        })
    }

    /// Decodes `bytes` (a key or value of `topic`) when a rule names its
    /// type; `None` when none does. A record that does not decode as that
    /// type is shown by field number, or as text, with the reason in the label.
    /// `error` is set when nothing could be decoded: a poison record when
    /// the bytes are at fault, not one when the files did not load.
    pub fn decode(&self, topic: &str, part: RecordPart, bytes: &[u8]) -> Option<DecodedPayload> {
        let (rule, target) = self.rule_for(topic, part)?;
        let lossy = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let Some(id) = target.id else {
            // The files did not load: the bytes are not at fault.
            let error = self.failed.as_deref().unwrap_or("not loaded");
            return Some(DecodedPayload {
                text: lossy(bytes),
                label: format!("PROTOBUF {} (local types not loaded: {error})", target.name),
                schema_ref: None,
                error: Some(DecodeError {
                    message: error.to_string(),
                    poison: false,
                }),
            });
        };
        let name = self.schema.message_full_name(id);
        let body = match rule.body(bytes) {
            Ok(body) => body,
            Err(reason) => {
                return Some(DecodedPayload {
                    text: lossy(bytes),
                    label: format!("PROTOBUF {name} (local; not decoded: {reason})"),
                    schema_ref: None,
                    error: Some(DecodeError {
                        message: format!("decode failed: {reason}"),
                        poison: true,
                    }),
                })
            }
        };
        Some(match self.schema.decode_message_id(id, body) {
            Ok(value) => DecodedPayload {
                text: value.to_string(),
                label: format!("PROTOBUF {name} (local)"),
                schema_ref: None,
                error: None,
            },
            Err(e) => match crate::codec::protobuf::decode_raw(body) {
                Ok(value) => DecodedPayload {
                    text: value.to_string(),
                    label: format!("PROTOBUF {name} (local; fields by number: {e})"),
                    schema_ref: None,
                    error: None,
                },
                Err(_) => DecodedPayload {
                    text: lossy(body),
                    label: format!("PROTOBUF {name} (local; decode failed: {e})"),
                    schema_ref: None,
                    error: Some(DecodeError {
                        message: format!("decode failed: {e}"),
                        poison: true,
                    }),
                },
            },
        })
    }
}

/// Parses every configured file and the files they import.
fn load_schema(config: &ProtobufDecoding, read: &mut ReadFile<'_>) -> KafkaResult<ProtoSchema> {
    if config.proto_files.is_empty() && config.descriptor_sets.is_empty() {
        return Err(config_err(
            "no .proto file or descriptor set to take message types from",
        ));
    }
    let mut parsed = Vec::new();
    let mut seen: HashSet<PathBuf> = HashSet::new();
    // (canonical path, name to show, bytes)
    let mut queue: VecDeque<(PathBuf, String, Vec<u8>)> = VecDeque::new();
    for file in &config.proto_files {
        let (canonical, bytes) = read(Path::new(file))
            .map_err(|e| config_err(format!("cannot read .proto file {file}: {e}")))?;
        if seen.insert(canonical.clone()) {
            queue.push_back((canonical, file.clone(), bytes));
        }
    }
    let includes: Vec<PathBuf> = config.include_paths.iter().map(PathBuf::from).collect();
    while let Some((canonical, shown, bytes)) = queue.pop_front() {
        let text = String::from_utf8(bytes)
            .map_err(|_| config_err(format!("{shown} is not UTF-8 text")))?;
        let file =
            ProtoSchema::parse_file(&text).map_err(|e| config_err(format!("{shown}: {e}")))?;
        for import in file.imports() {
            let own_dir = canonical.parent().map(Path::to_path_buf);
            let mut found = None;
            for dir in includes.iter().cloned().chain(own_dir) {
                match read(&dir.join(import)) {
                    Ok(hit) => {
                        found = Some(hit);
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(config_err(format!(
                            "cannot read {} (imported by {shown}): {e}",
                            dir.join(import).display()
                        )))
                    }
                }
            }
            match found {
                Some((path, bytes)) => {
                    if seen.insert(path.clone()) {
                        queue.push_back((path, import.clone(), bytes));
                    }
                }
                // Timestamp, Duration, wrappers and Empty are built in; other
                // google.protobuf types decode by field number.
                None if import.starts_with("google/protobuf/") => {}
                None => {
                    return Err(config_err(format!(
                        "import \"{import}\" of {shown} was not found; add the directory it is \
                         relative to as an include path (--proto-include)"
                    )))
                }
            }
        }
        parsed.push(file);
        if seen.len() > MAX_FILES {
            return Err(config_err(format!("more than {MAX_FILES} .proto files")));
        }
    }
    let mut descriptor_files = HashSet::new();
    for set in &config.descriptor_sets {
        let (_, bytes) = read(Path::new(set))
            .map_err(|e| config_err(format!("cannot read descriptor set {set}: {e}")))?;
        let files = ProtoSchema::parse_descriptor_set(&bytes)
            .map_err(|e| config_err(format!("{set}: {e}")))?;
        for (name, file) in files {
            // The same file in two sets (both built with --include_imports).
            if descriptor_files.insert(name) {
                parsed.push(file);
            }
        }
    }
    ProtoSchema::from_files(parsed).map_err(|e| config_err(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::collections::HashMap;

    /// Files in memory, by path with `/` separators.
    fn reader(files: &[(&str, &[u8])]) -> impl FnMut(&Path) -> std::io::Result<(PathBuf, Vec<u8>)> {
        let files: HashMap<String, Vec<u8>> = files
            .iter()
            .map(|(p, b)| (p.to_string(), b.to_vec()))
            .collect();
        move |path: &Path| {
            let key = path.to_string_lossy().replace('\\', "/");
            files
                .get(&key)
                .map(|b| (PathBuf::from(&key), b.clone()))
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, key))
        }
    }

    const COMMON: &str = r#"
        syntax = "proto3";
        package shop.common;
        enum Currency { CURRENCY_UNSPECIFIED = 0; KRW = 1; USD = 2; }
        message Money { int64 units = 1; Currency currency = 2; }
    "#;

    const ORDER: &str = r#"
        syntax = "proto3";
        package shop.v1;
        import "shop/common/money.proto";
        import public "google/protobuf/timestamp.proto";

        message OrderKey { string id = 1; }

        message Order {
          string id = 1;
          shop.common.Money total = 2;
          repeated Line lines = 3;
          map<string, string> tags = 4;
          oneof payment {
            string card = 5;
            bool cash = 6;
          }
          Status status = 7;
          google.protobuf.Timestamp at = 8;
          repeated int32 codes = 9;
          map<int32, shop.common.Money> refunds = 10;

          enum Status { STATUS_UNSPECIFIED = 0; PAID = 1; SHIPPED = 2; }
          message Line { string sku = 1; uint32 qty = 2; }
        }
    "#;

    fn files() -> Vec<(&'static str, &'static [u8])> {
        vec![
            ("protos/shop/v1/order.proto", ORDER.as_bytes()),
            ("protos/shop/common/money.proto", COMMON.as_bytes()),
        ]
    }

    fn config(rule: ProtoTopicRule) -> ProtobufDecoding {
        ProtobufDecoding {
            proto_files: vec!["protos/shop/v1/order.proto".into()],
            include_paths: vec!["protos".into()],
            descriptor_sets: vec![],
            topics: vec![rule],
        }
    }

    fn rule(topic: &str, value: &str) -> ProtoTopicRule {
        ProtoTopicRule {
            topic: topic.into(),
            value_type: Some(value.into()),
            ..Default::default()
        }
    }

    // --- a small protobuf writer for test records ---
    fn varint(mut v: u64, out: &mut Vec<u8>) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }
    fn tag(field: u64, wire: u64, out: &mut Vec<u8>) {
        varint(field << 3 | wire, out);
    }
    fn bytes_field(field: u64, b: &[u8], out: &mut Vec<u8>) {
        tag(field, 2, out);
        varint(b.len() as u64, out);
        out.extend_from_slice(b);
    }
    fn varint_field(field: u64, v: u64, out: &mut Vec<u8>) {
        tag(field, 0, out);
        varint(v, out);
    }

    /// An `Order` using every kind of field.
    fn order_bytes() -> Vec<u8> {
        let mut money = Vec::new();
        varint_field(1, 1500, &mut money);
        varint_field(2, 1, &mut money);
        let mut line1 = Vec::new();
        bytes_field(1, b"A-1", &mut line1);
        varint_field(2, 2, &mut line1);
        let mut line2 = Vec::new();
        bytes_field(1, b"B-2", &mut line2);
        let mut tag_entry = Vec::new();
        bytes_field(1, b"channel", &mut tag_entry);
        bytes_field(2, b"web", &mut tag_entry);
        let mut ts = Vec::new();
        varint_field(1, 1_700_000_000, &mut ts);
        let mut packed = Vec::new();
        varint(7, &mut packed);
        varint(300, &mut packed);
        let mut refund_money = Vec::new();
        varint_field(1, 10, &mut refund_money);
        varint_field(2, 2, &mut refund_money);
        let mut refund = Vec::new();
        varint_field(1, 3, &mut refund);
        bytes_field(2, &refund_money, &mut refund);

        let mut out = Vec::new();
        bytes_field(1, b"o-1", &mut out);
        bytes_field(2, &money, &mut out);
        bytes_field(3, &line1, &mut out);
        bytes_field(3, &line2, &mut out);
        bytes_field(4, &tag_entry, &mut out);
        varint_field(6, 1, &mut out);
        varint_field(7, 2, &mut out);
        bytes_field(8, &ts, &mut out);
        bytes_field(9, &packed, &mut out);
        bytes_field(10, &refund, &mut out);
        out
    }

    fn expected_order() -> Value {
        json!({
            "id": "o-1",
            "total": {"units": 1500, "currency": "KRW"},
            "lines": [{"sku": "A-1", "qty": 2}, {"sku": "B-2"}],
            "tags": {"channel": "web"},
            "cash": true,
            "status": "SHIPPED",
            "at": "2023-11-14T22:13:20Z",
            "codes": [7, 300],
            "refunds": {"3": {"units": 10, "currency": "USD"}},
        })
    }

    fn decoded(
        local: &LocalProtobuf,
        topic: &str,
        part: RecordPart,
        bytes: &[u8],
    ) -> (Value, String) {
        let d = local.decode(topic, part, bytes).expect("a rule matches");
        (
            serde_json::from_str(&d.text).unwrap_or(Value::String(d.text.clone())),
            d.label,
        )
    }

    #[test]
    fn proto_files_with_imports_decode_every_kind_of_field() {
        let mut read = reader(&files());
        let local =
            LocalProtobuf::load(&config(rule("orders", "shop.v1.Order")), &mut read).unwrap();
        let (value, label) = decoded(&local, "orders", RecordPart::Value, &order_bytes());
        assert_eq!(value, expected_order());
        assert_eq!(label, "PROTOBUF shop.v1.Order (local)");
        // No key type: keys are left to the other decoders.
        assert!(local.decode("orders", RecordPart::Key, b"k").is_none());
        // Another topic is not matched.
        assert!(local.decode("payments", RecordPart::Value, b"").is_none());
    }

    #[test]
    fn imports_are_also_found_next_to_the_importing_file() {
        let files = vec![
            (
                "dir/a.proto",
                br#"import "b.proto"; message A { B b = 1; }"#.as_slice(),
            ),
            ("dir/b.proto", br#"message B { string s = 1; }"#.as_slice()),
        ];
        let mut read = reader(&files);
        let config = ProtobufDecoding {
            proto_files: vec!["dir/a.proto".into()],
            topics: vec![rule("t", "A")],
            ..Default::default()
        };
        let local = LocalProtobuf::load(&config, &mut read).unwrap();
        let mut inner = Vec::new();
        bytes_field(1, b"x", &mut inner);
        let mut outer = Vec::new();
        bytes_field(1, &inner, &mut outer);
        let (value, _) = decoded(&local, "t", RecordPart::Value, &outer);
        assert_eq!(value, json!({"b": {"s": "x"}}));
    }

    #[test]
    fn a_missing_import_is_an_error_naming_it() {
        let files = vec![(
            "a.proto",
            br#"import "missing/x.proto"; message A {}"#.as_slice(),
        )];
        let config = ProtobufDecoding {
            proto_files: vec!["a.proto".into()],
            topics: vec![rule("t", "A")],
            ..Default::default()
        };
        let e = LocalProtobuf::load(&config, &mut reader(&files))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("missing/x.proto") && e.contains("--proto-include"),
            "{e}"
        );
    }

    #[test]
    fn unknown_or_ambiguous_types_and_bad_rules_are_refused() {
        let ambiguous = br#"package a; message M {} message N { message M {} }"#;
        let files = vec![("x.proto", ambiguous.as_slice())];
        let load = |rule: ProtoTopicRule| {
            let config = ProtobufDecoding {
                proto_files: vec!["x.proto".into()],
                topics: vec![rule],
                ..Default::default()
            };
            LocalProtobuf::load(&config, &mut reader(&files)).map_err(|e| e.to_string())
        };
        let e = load(rule("t", "Nope")).unwrap_err();
        assert!(
            e.contains("no message type Nope") && e.contains("a.M"),
            "{e}"
        );
        // `a.M` is exact; `M` is both a.M and a.N.M.
        assert!(load(rule("t", "a.M")).is_ok());
        assert!(load(rule("t", ".a.N.M")).is_ok());
        assert!(load(rule("t", "N.M")).is_ok());
        let e = load(rule("t", "M")).unwrap_err();
        assert!(e.contains("ambiguous"), "{e}");
        let e = load(ProtoTopicRule {
            topic: "t".into(),
            ..Default::default()
        })
        .unwrap_err();
        assert!(e.contains("no key or value type"), "{e}");
        assert!(load(rule("/orders(/", "a.M")).is_err());
        let none = ProtobufDecoding::default();
        assert!(LocalProtobuf::load(&none, &mut reader(&[])).is_err());
    }

    #[test]
    fn topic_patterns_exact_glob_and_regex() {
        let p = |s: &str| TopicPattern::parse(s).unwrap();
        assert!(p("orders").matches("orders"));
        assert!(!p("orders").matches("orders-v2"));
        assert!(p("orders.*").matches("orders.eu"));
        assert!(p("orders.*").matches("orders."));
        assert!(!p("orders.*").matches("Orders.eu"));
        assert!(p("o?ders-*-v1").matches("orders-eu-v1"));
        assert!(p("/orders-v[0-9]+/").matches("orders-v12"));
        // A regex must match the whole name.
        assert!(!p("/orders-v[0-9]+/").matches("x-orders-v12"));
        assert!(!p("/orders/").matches("orders-v1"));
        // A lone slash is a (strange) topic name, not a regex.
        assert!(p("/").matches("/"));
    }

    #[test]
    fn first_matching_rule_with_a_type_for_the_part_wins() {
        let mut read = reader(&files());
        let mut config = config(ProtoTopicRule {
            topic: "orders".into(),
            key_type: Some("OrderKey".into()),
            ..Default::default()
        });
        config.topics.push(rule("orders*", "shop.v1.Order"));
        config.topics.push(rule("orders", "shop.v1.OrderKey"));
        let local = LocalProtobuf::load(&config, &mut read).unwrap();
        assert_eq!(
            local.message_type("orders", RecordPart::Key),
            Some("shop.v1.OrderKey")
        );
        assert_eq!(
            local.message_type("orders", RecordPart::Value),
            Some("shop.v1.Order")
        );
        let mut key = Vec::new();
        bytes_field(1, b"o-1", &mut key);
        let (value, _) = decoded(&local, "orders", RecordPart::Key, &key);
        assert_eq!(value, json!({"id": "o-1"}));
    }

    #[test]
    fn skip_bytes_and_wire_header_modes() {
        let mut read = reader(&files());
        let order = order_bytes();
        let mut confluent = vec![0, 0, 0, 0, 42, 0];
        confluent.extend_from_slice(&order);
        let mut prefixed = b"XY".to_vec();
        prefixed.extend_from_slice(&confluent);

        let load = |r: ProtoTopicRule, read: &mut ReadFile<'_>| {
            LocalProtobuf::load(&config(r), read).unwrap()
        };
        // auto strips a header when there is one, and decodes plain bytes too.
        let auto = load(rule("t", "shop.v1.Order"), &mut read);
        assert_eq!(
            decoded(&auto, "t", RecordPart::Value, &confluent).0,
            expected_order()
        );
        assert_eq!(
            decoded(&auto, "t", RecordPart::Value, &order).0,
            expected_order()
        );

        // skip_bytes comes first.
        let skip = load(
            ProtoTopicRule {
                skip_bytes: 2,
                ..rule("t", "shop.v1.Order")
            },
            &mut read,
        );
        assert_eq!(
            decoded(&skip, "t", RecordPart::Value, &prefixed).0,
            expected_order()
        );
        let (_, label) = decoded(&skip, "t", RecordPart::Value, b"X");
        assert!(label.contains("shorter than skip_bytes 2"), "{label}");

        // confluent requires the header.
        let required = load(
            ProtoTopicRule {
                wire_header: WireHeader::Confluent,
                ..rule("t", "shop.v1.Order")
            },
            &mut read,
        );
        assert_eq!(
            decoded(&required, "t", RecordPart::Value, &confluent).0,
            expected_order()
        );
        let (_, label) = decoded(&required, "t", RecordPart::Value, &order);
        assert!(label.contains("no Confluent wire-format header"), "{label}");

        // none decodes the header as message bytes, which fails.
        let none = load(
            ProtoTopicRule {
                wire_header: WireHeader::None,
                ..rule("t", "shop.v1.Order")
            },
            &mut read,
        );
        let (_, label) = decoded(&none, "t", RecordPart::Value, &confluent);
        assert!(label.contains("local;"), "{label}");
    }

    #[test]
    fn undecodable_bytes_fall_back_with_the_reason() {
        let mut read = reader(&files());
        let local = LocalProtobuf::load(&config(rule("t", "shop.v1.Order")), &mut read).unwrap();
        // A length running past the end.
        let (value, label) = decoded(&local, "t", RecordPart::Value, &[0x0a, 0x10, b'a']);
        assert!(label.contains("decode failed"), "{label}");
        assert_eq!(value, Value::String("\n\u{10}a".into()));
    }

    #[test]
    fn wire_header_parses_and_config_round_trips() {
        assert_eq!("Confluent".parse::<WireHeader>(), Ok(WireHeader::Confluent));
        assert_eq!("none".parse::<WireHeader>(), Ok(WireHeader::None));
        assert!("magic".parse::<WireHeader>().is_err());
        let config = ProtobufDecoding {
            proto_files: vec!["a.proto".into()],
            topics: vec![
                rule("orders", "shop.v1.Order"),
                ProtoTopicRule {
                    topic: "/x/".into(),
                    key_type: Some("K".into()),
                    skip_bytes: 3,
                    wire_header: WireHeader::None,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let text = serde_json::to_string(&config).unwrap();
        // Defaults are left out.
        assert!(
            !text.contains("include_paths") && !text.contains("\"auto\""),
            "{text}"
        );
        assert!(text.contains("\"wire_header\":\"none\""), "{text}");
        assert_eq!(
            serde_json::from_str::<ProtobufDecoding>(&text).unwrap(),
            config
        );
        assert!(ProtobufDecoding::default().is_empty());
    }

    // --- descriptor sets ---

    /// A FileDescriptorProto for `shop/v1/order.proto` as protoc writes it,
    /// built by hand: Order { string id = 1; map<string, int32> counts = 2;
    /// oneof pay { string card = 3; bool cash = 4; } Status status = 5;
    /// repeated Line lines = 6; optional int64 n = 7; Neg neg = 8; } with
    /// nested enum Status and nested message Line, plus a top-level enum
    /// Neg { M = -1; }.
    fn order_descriptor() -> Vec<u8> {
        fn field(
            name: &str,
            number: u64,
            label: u64,
            ty: u64,
            type_name: Option<&str>,
            extra: &[(u64, u64)],
        ) -> Vec<u8> {
            let mut f = Vec::new();
            bytes_field(1, name.as_bytes(), &mut f);
            varint_field(3, number, &mut f);
            varint_field(4, label, &mut f);
            varint_field(5, ty, &mut f);
            if let Some(t) = type_name {
                bytes_field(6, t.as_bytes(), &mut f);
            }
            for &(n, v) in extra {
                varint_field(n, v, &mut f);
            }
            f
        }
        fn named(name: &str) -> Vec<u8> {
            let mut m = Vec::new();
            bytes_field(1, name.as_bytes(), &mut m);
            m
        }
        let mut entry = named("CountsEntry");
        bytes_field(2, &field("key", 1, 1, 9, None, &[]), &mut entry);
        bytes_field(2, &field("value", 2, 1, 5, None, &[]), &mut entry);
        let mut options = Vec::new();
        varint_field(7, 1, &mut options);
        bytes_field(7, &options, &mut entry);

        let mut status = named("Status");
        for (name, n) in [("STATUS_UNSPECIFIED", 0u64), ("PAID", 1)] {
            let mut v = named(name);
            varint_field(2, n, &mut v);
            bytes_field(2, &v, &mut status);
        }
        let mut line = named("Line");
        bytes_field(2, &field("sku", 1, 1, 9, None, &[]), &mut line);

        let mut order = named("Order");
        bytes_field(2, &field("id", 1, 1, 9, None, &[]), &mut order);
        bytes_field(
            2,
            &field("counts", 2, 3, 11, Some(".shop.v1.Order.CountsEntry"), &[]),
            &mut order,
        );
        bytes_field(2, &field("card", 3, 1, 9, None, &[(9, 0)]), &mut order);
        bytes_field(2, &field("cash", 4, 1, 8, None, &[(9, 0)]), &mut order);
        bytes_field(
            2,
            &field("status", 5, 1, 14, Some(".shop.v1.Order.Status"), &[]),
            &mut order,
        );
        bytes_field(
            2,
            &field("lines", 6, 3, 11, Some(".shop.v1.Order.Line"), &[]),
            &mut order,
        );
        bytes_field(
            2,
            &field("n", 7, 1, 3, None, &[(9, 1), (17, 1)]),
            &mut order,
        );
        bytes_field(
            2,
            &field("neg", 8, 1, 14, Some(".shop.v1.Neg"), &[]),
            &mut order,
        );
        bytes_field(3, &entry, &mut order);
        bytes_field(3, &line, &mut order);
        bytes_field(4, &status, &mut order);
        bytes_field(8, &named("pay"), &mut order);
        bytes_field(8, &named("_n"), &mut order);

        let mut neg = named("Neg");
        let mut m = named("M");
        varint_field(2, u64::MAX, &mut m); // -1
        bytes_field(2, &m, &mut neg);

        let mut file = Vec::new();
        bytes_field(1, b"shop/v1/order.proto", &mut file);
        bytes_field(2, b"shop.v1", &mut file);
        bytes_field(3, b"google/protobuf/timestamp.proto", &mut file);
        bytes_field(4, &order, &mut file);
        bytes_field(5, &neg, &mut file);
        bytes_field(12, b"proto3", &mut file);
        let mut set = Vec::new();
        bytes_field(1, &file, &mut set);
        set
    }

    #[test]
    fn descriptor_set_decodes_maps_oneofs_enums_and_nested_messages() {
        let set = order_descriptor();
        let files = vec![("set.pb", set.as_slice())];
        let config = ProtobufDecoding {
            descriptor_sets: vec!["set.pb".into()],
            topics: vec![rule("t", "shop.v1.Order")],
            ..Default::default()
        };
        let local = LocalProtobuf::load(&config, &mut reader(&files)).unwrap();

        let mut entry = Vec::new();
        bytes_field(1, b"a", &mut entry);
        varint_field(2, 5, &mut entry);
        let mut line = Vec::new();
        bytes_field(1, b"S", &mut line);
        let mut record = Vec::new();
        bytes_field(1, b"o-9", &mut record);
        bytes_field(2, &entry, &mut record);
        bytes_field(3, b"4111", &mut record);
        varint_field(5, 1, &mut record);
        bytes_field(6, &line, &mut record);
        varint_field(7, 42, &mut record);
        varint_field(8, u64::MAX, &mut record); // -1 as int32
        let (value, label) = decoded(&local, "t", RecordPart::Value, &record);
        assert_eq!(
            value,
            json!({"id": "o-9", "counts": {"a": 5}, "card": "4111", "status": "PAID",
                   "lines": [{"sku": "S"}], "n": 42, "neg": "M"})
        );
        assert_eq!(label, "PROTOBUF shop.v1.Order (local)");
        // The map entry is not a message type of its own.
        let e = LocalProtobuf::load(
            &ProtobufDecoding {
                topics: vec![rule("t", "CountsEntry")],
                ..config.clone()
            },
            &mut reader(&files),
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("no message type CountsEntry"), "{e}");
        // Nested types are found by their full or a unique short name.
        assert!(LocalProtobuf::load(
            &ProtobufDecoding {
                topics: vec![rule("t", "Order.Line")],
                ..config.clone()
            },
            &mut reader(&files),
        )
        .is_ok());
    }

    #[test]
    fn descriptor_files_keep_names_imports_and_oneof_groups() {
        let set = order_descriptor();
        let files = ProtoSchema::parse_descriptor_set(&set).unwrap();
        assert_eq!(files.len(), 1);
        let (name, file) = &files[0];
        assert_eq!(name, "shop/v1/order.proto");
        assert_eq!(file.imports(), ["google/protobuf/timestamp.proto"]);
        let schema = ProtoSchema::from_files(vec![file.clone()]).unwrap();
        let entries = schema
            .field_entries(Some("shop.v1.Order"), &Default::default())
            .unwrap();
        let text = format!("{entries:?}");
        // card and cash are in oneof `pay`; proto3 `optional` n is not.
        assert!(text.contains("pay"), "{text}");
        assert!(!text.contains("\"_n\""), "{text}");
    }

    // testdata/proto: the same files as ORDER and COMMON (plus `optional
    // sint64 delta = 11`), and `orders.binpb` built from them by buf 1.47.2:
    // `buf build --exclude-source-info -o orders.binpb` (a FileDescriptorSet
    // with the imports, google/protobuf/timestamp.proto included).
    const ORDER_FILE: &str = include_str!("../../testdata/proto/shop/v1/order.proto");
    const MONEY_FILE: &str = include_str!("../../testdata/proto/shop/common/money.proto");
    const ORDERS_SET: &[u8] = include_bytes!("../../testdata/proto/orders.binpb");

    #[test]
    fn a_buf_built_descriptor_set_decodes_like_the_proto_files() {
        let files = vec![
            ("p/shop/v1/order.proto", ORDER_FILE.as_bytes()),
            ("p/shop/common/money.proto", MONEY_FILE.as_bytes()),
            ("orders.binpb", ORDERS_SET),
        ];
        let rules = vec![
            rule("orders", "shop.v1.Order"),
            ProtoTopicRule {
                topic: "orders".into(),
                key_type: Some("OrderKey".into()),
                ..Default::default()
            },
        ];
        let from_text = ProtobufDecoding {
            proto_files: vec!["p/shop/v1/order.proto".into()],
            include_paths: vec!["p".into()],
            topics: rules.clone(),
            ..Default::default()
        };
        let from_set = ProtobufDecoding {
            descriptor_sets: vec!["orders.binpb".into()],
            topics: rules,
            ..Default::default()
        };
        let mut record = order_bytes();
        varint_field(11, 5, &mut record); // delta = -3 (zig-zag)
        let mut expected = expected_order();
        expected["delta"] = json!(-3);
        let mut key = Vec::new();
        bytes_field(1, b"o-1", &mut key);
        for config in [from_text, from_set] {
            let local = LocalProtobuf::load(&config, &mut reader(&files)).unwrap();
            assert_eq!(
                decoded(&local, "orders", RecordPart::Value, &record).0,
                expected,
                "{config:?}"
            );
            assert_eq!(
                decoded(&local, "orders", RecordPart::Key, &key).0,
                json!({"id": "o-1"})
            );
        }
        let names: Vec<String> = ProtoSchema::parse_descriptor_set(ORDERS_SET)
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert!(
            names.contains(&"google/protobuf/timestamp.proto".to_string()),
            "{names:?}"
        );
        assert!(
            names.contains(&"shop/v1/order.proto".to_string()),
            "{names:?}"
        );
    }

    #[test]
    fn garbage_is_not_a_descriptor_set() {
        for bad in [&b""[..], b"\x0a\x05abc", b"\x12\x00", b"hello"] {
            assert!(ProtoSchema::parse_descriptor_set(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn descriptor_set_and_proto_files_load_together() {
        let set = order_descriptor();
        let mut all = files();
        all.push(("set.pb", set.as_slice()));
        let config = ProtobufDecoding {
            proto_files: vec!["protos/shop/v1/order.proto".into()],
            include_paths: vec!["protos".into()],
            descriptor_sets: vec!["set.pb".into(), "set.pb".into()],
            topics: vec![rule("t", "shop.common.Money")],
        };
        let local = LocalProtobuf::load(&config, &mut reader(&all)).unwrap();
        let mut money = Vec::new();
        varint_field(1, 7, &mut money);
        assert_eq!(
            decoded(&local, "t", RecordPart::Value, &money).0,
            json!({"units": 7})
        );
    }

    #[test]
    fn descriptor_set_groups_decode_as_their_message() {
        // proto2: message M { optional group G = 1 { optional int32 x = 1; } }
        let mut x = Vec::new();
        bytes_field(1, b"x", &mut x);
        varint_field(3, 1, &mut x);
        varint_field(4, 1, &mut x);
        varint_field(5, 5, &mut x);
        let mut group = Vec::new();
        bytes_field(1, b"G", &mut group);
        bytes_field(2, &x, &mut group);
        let mut g = Vec::new();
        bytes_field(1, b"g", &mut g);
        varint_field(3, 1, &mut g);
        varint_field(4, 1, &mut g);
        varint_field(5, 10, &mut g); // TYPE_GROUP
        bytes_field(6, b".p.M.G", &mut g);
        let mut m = Vec::new();
        bytes_field(1, b"M", &mut m);
        bytes_field(2, &g, &mut m);
        bytes_field(3, &group, &mut m);
        let mut file = Vec::new();
        bytes_field(1, b"m.proto", &mut file);
        bytes_field(2, b"p", &mut file);
        bytes_field(4, &m, &mut file);
        let mut set = Vec::new();
        bytes_field(1, &file, &mut set);

        let files = vec![("set.pb", set.as_slice())];
        let config = ProtobufDecoding {
            descriptor_sets: vec!["set.pb".into()],
            topics: vec![rule("t", "p.M")],
            ..Default::default()
        };
        let local = LocalProtobuf::load(&config, &mut reader(&files)).unwrap();
        let (value, label) = decoded(&local, "t", RecordPart::Value, &[0x0b, 0x08, 0x2a, 0x0c]);
        assert_eq!(value, json!({"g": {"x": 42}}));
        assert_eq!(label, "PROTOBUF p.M (local)");
    }

    #[test]
    fn files_that_do_not_load_leave_their_topics_undecoded_with_the_error() {
        let broken = ProtobufDecoding {
            proto_files: vec!["gone.proto".into()],
            topics: vec![
                ProtoTopicRule {
                    topic: "orders.*".into(),
                    key_type: Some("shop.v1.OrderKey".into()),
                    value_type: Some("shop.v1.Order".into()),
                    ..Default::default()
                },
                rule("/[bad/", "X"),
            ],
            ..Default::default()
        };
        let (local, error) = LocalProtobuf::load_or_unavailable(&broken, &mut reader(&[]));
        let error = error.expect("the file is missing").to_string();
        assert!(error.contains("gone.proto"), "{error}");
        assert_eq!(local.load_error(), Some(error.as_str()));
        let d = local
            .decode("orders.eu", RecordPart::Value, b"\x0a\x01x")
            .expect("the rule still matches");
        assert_eq!(d.text, "\n\u{1}x");
        assert_eq!(
            d.label,
            format!("PROTOBUF shop.v1.Order (local types not loaded: {error})")
        );
        assert_eq!(
            local.message_type("orders.eu", RecordPart::Key),
            Some("shop.v1.OrderKey")
        );
        // Other topics are left to the other decoders.
        assert!(local.decode("payments", RecordPart::Value, b"x").is_none());

        // Files that load: no error.
        let (local, error) = LocalProtobuf::load_or_unavailable(
            &config(rule("orders", "Order")),
            &mut reader(&files()),
        );
        assert!(error.is_none() && local.load_error().is_none());
    }

    #[test]
    fn a_load_failure_is_a_decode_error_but_not_poison() {
        let broken = ProtobufDecoding {
            proto_files: vec!["gone.proto".into()],
            topics: vec![rule("orders", "shop.v1.Order")],
            ..Default::default()
        };
        let (local, error) = LocalProtobuf::load_or_unavailable(&broken, &mut reader(&[]));
        let error = error.expect("the file is missing").to_string();
        let d = local
            .decode(
                "orders",
                RecordPart::Value,
                b"
x",
            )
            .expect("the rule still matches");
        // The record could not be decoded, but the bytes are not at fault.
        assert!(d.failed());
        assert_eq!(
            d.error,
            Some(DecodeError {
                message: error,
                poison: false,
            })
        );

        // Files that load: a record decodes without an error, and bytes the
        // rule cannot take (no wire-format header where one is required)
        // make a poison record.
        let local = LocalProtobuf::load(&config(rule("orders", "Order")), &mut reader(&files()))
            .expect("the files load");
        let d = local
            .decode("orders", RecordPart::Value, &[])
            .expect("the rule matches");
        assert_eq!(d.error, None);
        let mut strict = config(rule("orders", "Order"));
        strict.topics[0].wire_header = WireHeader::Confluent;
        let local = LocalProtobuf::load(&strict, &mut reader(&files())).expect("the files load");
        let d = local
            .decode("orders", RecordPart::Value, &[0x08, 1])
            .expect("the rule matches");
        assert!(d.error.as_ref().is_some_and(|e| e.poison), "{:?}", d.error);
    }
}
