//! Schemas inferred from sampled JSON records, for topics that have none:
//! JSON Schema (draft 2020-12), Avro and Protobuf (proto3). No I/O.
//!
//! [`Sampler`] folds every sampled value into one shape per place (types
//! seen, how often each object key was present, string formats, numeric
//! range, a few distinct string values), so memory stays bounded by the
//! number of distinct places, not by the number of samples. [`Sampler::infer`]
//! then writes the schema in the asked format with a report: samples used,
//! how often each field was present, and the places where values of
//! different types met (a conflict, written as a union).
//!
//! Output is deterministic: fields are sorted by name, and nothing depends
//! on the order the samples arrived in.
//!
//! Enum values are record data: they are only collected when
//! [`InferOptions::enums`] asks for them, never under a key that reads as
//! sensitive (passwords, tokens, accounts, names) and never for a value
//! the PII masking would change.

mod avro;
mod json_schema;
mod protobuf;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::Serialize;
use serde_json::Value;

/// Values nested deeper than this are counted but not looked into.
const MAX_DEPTH: usize = 32;
/// Distinct keys at one place above which an object is a map and its keys
/// are no longer kept one by one.
const MAX_OBJECT_KEYS: usize = 200;
/// A place with more distinct keys than this, none of them present in at
/// least half of the objects, is a map (keys are data: ids, names, dates).
const MAP_MIN_KEYS: usize = 8;
/// Distinct string values kept per place; more and the place is no enum.
const TRACKED_VALUES: usize = 64;
/// An enum value is at most this long.
const MAX_ENUM_VALUE_CHARS: usize = 64;
/// An enum needs at least this many string observations.
const MIN_ENUM_OBSERVATIONS: u64 = 5;
/// Epoch milliseconds read as timestamps (with logical types): 2000-01-01
/// up to 2100-01-01.
const EPOCH_MS_RANGE: std::ops::RangeInclusive<i128> = 946_684_800_000..=4_102_444_800_000;

/// The schema language to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum InferFormat {
    JsonSchema,
    Avro,
    Protobuf,
}

impl InferFormat {
    /// The Schema Registry `schemaType` of this format.
    pub fn schema_type(self) -> &'static str {
        match self {
            InferFormat::JsonSchema => "JSON",
            InferFormat::Avro => "AVRO",
            InferFormat::Protobuf => "PROTOBUF",
        }
    }

    /// The usual file extension.
    pub fn extension(self) -> &'static str {
        match self {
            InferFormat::JsonSchema => "json",
            InferFormat::Avro => "avsc",
            InferFormat::Protobuf => "proto",
        }
    }
}

impl fmt::Display for InferFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            InferFormat::JsonSchema => "json-schema",
            InferFormat::Avro => "avro",
            InferFormat::Protobuf => "protobuf",
        })
    }
}

impl FromStr for InferFormat {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.to_ascii_lowercase().as_str() {
            "json-schema" | "jsonschema" | "json" => Ok(InferFormat::JsonSchema),
            "avro" => Ok(InferFormat::Avro),
            "protobuf" | "proto" => Ok(InferFormat::Protobuf),
            other => Err(format!(
                "unknown schema format '{other}' (json-schema, avro or protobuf)"
            )),
        }
    }
}

/// How the schema is written.
#[derive(Debug, Clone)]
pub struct InferOptions {
    /// A field is required when present in at least this share of the
    /// objects at its place (0.0 to 1.0; 1.0: in every one).
    pub required_ratio: f64,
    /// Write strings with few distinct values as enums (JSON Schema `enum`,
    /// Avro `enum`; Protobuf keeps strings).
    pub enums: bool,
    /// Most distinct values an enum may have.
    pub max_enum_values: usize,
    /// JSON Schema: allow properties that were not seen
    /// (`additionalProperties` left out) or not (`false`).
    pub additional_properties: bool,
    /// Avro `timestamp-millis` for integers that all read as epoch
    /// milliseconds and `uuid` for UUID strings; Protobuf
    /// `google.protobuf.Timestamp` for RFC 3339 date-times.
    pub logical_types: bool,
    /// What the schema is named after, usually the topic: the JSON Schema
    /// `title`, the Avro record and Protobuf message name (made a valid
    /// name).
    pub name: String,
    /// Avro namespace / Protobuf package.
    pub namespace: Option<String>,
}

impl Default for InferOptions {
    fn default() -> Self {
        Self {
            required_ratio: 1.0,
            enums: false,
            max_enum_values: 10,
            additional_properties: true,
            logical_types: false,
            name: "Record".to_string(),
            namespace: None,
        }
    }
}

/// Why no schema could be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferError(pub String);

impl fmt::Display for InferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InferError {}

/// What happened to one sampled payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Added {
    /// Parsed and folded in.
    Used,
    /// Not JSON (and not taken as a string).
    NotJson,
    /// Schema Registry wire format with this schema id.
    SchemaEncoded(u32),
}

/// An inferred schema and its report.
#[derive(Debug, Clone, Serialize)]
pub struct Inferred {
    pub format: InferFormat,
    /// The schema text (pretty JSON, or `.proto` text).
    pub schema: String,
    pub report: InferReport,
}

/// What the schema was inferred from and where it is uncertain.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct InferReport {
    /// Values folded in.
    pub samples: u64,
    /// Every field of every record place, in schema order.
    pub fields: Vec<FieldReport>,
    /// Places where values of different types met.
    pub conflicts: Vec<Conflict>,
    /// Choices the format forced (maps for unnameable keys, guessed types).
    pub notes: Vec<String>,
}

/// One field: where it is, how often it was there and what it held.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FieldReport {
    /// `$.a.b`, `$.items[*].sku`, `$.labels.*` for map values.
    pub path: String,
    /// JSON types seen, `null` included.
    pub types: Vec<&'static str>,
    /// Objects at this place that had the field...
    pub present: u64,
    /// ...out of this many.
    pub objects: u64,
    pub ratio: f64,
    pub required: bool,
    pub nullable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<&'static str>,
    /// Number of enum values, when written as an enum.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enum_values: Option<usize>,
}

/// Values of more than one type at one place.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Conflict {
    pub path: String,
    /// The JSON types seen (without `null`), with how many values each.
    pub types: Vec<(&'static str, u64)>,
}

/// String formats, as bits: a place has a format when every string there
/// matches it.
mod fmt_bits {
    pub const DATE_TIME: u8 = 1;
    pub const DATE: u8 = 2;
    pub const UUID: u8 = 4;
    pub const EMAIL: u8 = 8;
    pub const URI: u8 = 16;
    pub const ALL: u8 = DATE_TIME | DATE | UUID | EMAIL | URI;
}

#[derive(Debug, Clone, Default)]
struct StringShape {
    count: u64,
    /// Formats every string so far matched.
    formats: u8,
    values: BTreeMap<String, u64>,
    /// Too many distinct values, or one that may not become an enum value.
    no_enum: bool,
}

#[derive(Debug, Clone, Default)]
struct ArrayShape {
    count: u64,
    empty: u64,
    items: Shape,
}

#[derive(Debug, Clone, Default)]
struct ObjectShape {
    count: u64,
    fields: BTreeMap<String, Shape>,
    /// Values of keys past [`MAX_OBJECT_KEYS`], folded together; the place
    /// is a map.
    overflow: Option<Box<Shape>>,
    /// A key read as data rather than a field name: the place is a map.
    data_keys: bool,
}

/// Everything seen at one place.
#[derive(Debug, Clone, Default)]
struct Shape {
    /// Values seen here (nulls included): the times a field was present.
    count: u64,
    nulls: u64,
    bools: u64,
    ints: u64,
    floats: u64,
    int_min: i128,
    int_max: i128,
    /// Values nested past [`MAX_DEPTH`].
    deep: u64,
    strings: Option<Box<StringShape>>,
    array: Option<Box<ArrayShape>>,
    object: Option<Box<ObjectShape>>,
}

/// JSON types, in the order schemas list them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Object,
    Array,
    String,
    Integer,
    Number,
    Boolean,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Object => "object",
            Kind::Array => "array",
            Kind::String => "string",
            Kind::Integer => "integer",
            Kind::Number => "number",
            Kind::Boolean => "boolean",
        }
    }
}

impl Shape {
    fn observe(&mut self, value: &Value, depth: usize, sensitive: bool) {
        self.count += 1;
        if depth > MAX_DEPTH {
            self.deep += 1;
            return;
        }
        match value {
            Value::Null => self.nulls += 1,
            Value::Bool(_) => self.bools += 1,
            Value::Number(n) => {
                let int = n
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| n.as_u64().map(i128::from));
                match int {
                    Some(i) => {
                        if self.ints == 0 {
                            self.int_min = i;
                            self.int_max = i;
                        } else {
                            self.int_min = self.int_min.min(i);
                            self.int_max = self.int_max.max(i);
                        }
                        self.ints += 1;
                    }
                    None => self.floats += 1,
                }
            }
            Value::String(s) => {
                let shape = self.strings.get_or_insert_with(|| {
                    Box::new(StringShape {
                        formats: fmt_bits::ALL,
                        ..StringShape::default()
                    })
                });
                shape.count += 1;
                shape.formats &= string_formats(s);
                if !shape.no_enum {
                    if sensitive || !enum_safe(s) {
                        shape.no_enum = true;
                        shape.values.clear();
                    } else {
                        *shape.values.entry(s.clone()).or_default() += 1;
                        if shape.values.len() > TRACKED_VALUES {
                            shape.no_enum = true;
                            shape.values.clear();
                        }
                    }
                }
            }
            Value::Array(items) => {
                let shape = self.array.get_or_insert_with(Box::default);
                shape.count += 1;
                if items.is_empty() {
                    shape.empty += 1;
                }
                for item in items {
                    shape.items.observe(item, depth + 1, sensitive);
                }
            }
            Value::Object(map) => {
                let shape = self.object.get_or_insert_with(Box::default);
                shape.count += 1;
                for (key, child) in map {
                    if !field_like(key) {
                        shape.data_keys = true;
                    }
                    let sensitive = sensitive || sensitive_key(key);
                    if let Some(field) = shape.fields.get_mut(key) {
                        field.observe(child, depth + 1, sensitive);
                    } else if shape.fields.len() < MAX_OBJECT_KEYS {
                        let mut field = Shape::default();
                        field.observe(child, depth + 1, sensitive);
                        shape.fields.insert(key.clone(), field);
                    } else {
                        shape.overflow.get_or_insert_with(Box::default).observe(
                            child,
                            depth + 1,
                            sensitive,
                        );
                    }
                }
            }
        }
    }

    /// Folds `other` into this shape (map values from different keys).
    fn merge(&mut self, other: &Shape) {
        if other.ints > 0 {
            if self.ints == 0 {
                self.int_min = other.int_min;
                self.int_max = other.int_max;
            } else {
                self.int_min = self.int_min.min(other.int_min);
                self.int_max = self.int_max.max(other.int_max);
            }
        }
        self.count += other.count;
        self.nulls += other.nulls;
        self.bools += other.bools;
        self.ints += other.ints;
        self.floats += other.floats;
        self.deep += other.deep;
        if let Some(theirs) = &other.strings {
            match &mut self.strings {
                None => self.strings = Some(theirs.clone()),
                Some(mine) => {
                    mine.count += theirs.count;
                    mine.formats &= theirs.formats;
                    mine.no_enum |= theirs.no_enum;
                    if mine.no_enum {
                        mine.values.clear();
                    } else {
                        for (v, n) in &theirs.values {
                            *mine.values.entry(v.clone()).or_default() += n;
                        }
                        if mine.values.len() > TRACKED_VALUES {
                            mine.no_enum = true;
                            mine.values.clear();
                        }
                    }
                }
            }
        }
        if let Some(theirs) = &other.array {
            let mine = self.array.get_or_insert_with(Box::default);
            mine.count += theirs.count;
            mine.empty += theirs.empty;
            mine.items.merge(&theirs.items);
        }
        if let Some(theirs) = &other.object {
            let mine = self.object.get_or_insert_with(Box::default);
            mine.count += theirs.count;
            mine.data_keys |= theirs.data_keys;
            for (key, field) in &theirs.fields {
                if let Some(into) = mine.fields.get_mut(key) {
                    into.merge(field);
                } else if mine.fields.len() < MAX_OBJECT_KEYS {
                    mine.fields.insert(key.clone(), field.clone());
                } else {
                    mine.overflow.get_or_insert_with(Box::default).merge(field);
                }
            }
            if let Some(overflow) = &theirs.overflow {
                mine.overflow
                    .get_or_insert_with(Box::default)
                    .merge(overflow);
            }
        }
    }

    /// The non-null types seen here; integers and fractions together are
    /// one `number`.
    fn kinds(&self) -> Vec<Kind> {
        let mut kinds = Vec::new();
        if self.object.is_some() {
            kinds.push(Kind::Object);
        }
        if self.array.is_some() {
            kinds.push(Kind::Array);
        }
        if self.strings.is_some() {
            kinds.push(Kind::String);
        }
        if self.floats > 0 {
            kinds.push(Kind::Number);
        } else if self.ints > 0 {
            kinds.push(Kind::Integer);
        }
        if self.bools > 0 {
            kinds.push(Kind::Boolean);
        }
        kinds
    }

    fn nullable(&self) -> bool {
        self.nulls > 0
    }

    /// The string format every string here matched, when there were only
    /// strings (and nulls).
    fn format(&self) -> Option<&'static str> {
        let strings = self.strings.as_ref()?;
        if self.kinds() != [Kind::String] || strings.count == 0 {
            return None;
        }
        let f = strings.formats;
        [
            (fmt_bits::DATE_TIME, "date-time"),
            (fmt_bits::DATE, "date"),
            (fmt_bits::UUID, "uuid"),
            (fmt_bits::EMAIL, "email"),
            (fmt_bits::URI, "uri"),
        ]
        .into_iter()
        .find(|(bit, _)| f & bit != 0)
        .map(|(_, name)| name)
    }

    /// The enum values (sorted), when the options ask for enums and this
    /// place qualifies: strings only, no format, few distinct values, each
    /// seen on average at least twice.
    fn enum_values(&self, opts: &InferOptions) -> Option<Vec<String>> {
        if !opts.enums {
            return None;
        }
        let strings = self.strings.as_ref()?;
        if self.kinds() != [Kind::String]
            || strings.no_enum
            || self.format().is_some()
            || strings.values.is_empty()
            || strings.values.len() > opts.max_enum_values
            || strings.count < MIN_ENUM_OBSERVATIONS
            || strings.count < 2 * strings.values.len() as u64
        {
            return None;
        }
        Some(strings.values.keys().cloned().collect())
    }

    /// Integers that all read as epoch milliseconds.
    fn epoch_millis(&self) -> bool {
        self.kinds() == [Kind::Integer]
            && EPOCH_MS_RANGE.contains(&self.int_min)
            && EPOCH_MS_RANGE.contains(&self.int_max)
    }

    /// Integers past `i64::MAX` were seen.
    fn beyond_i64(&self) -> bool {
        self.ints > 0 && self.int_max > i128::from(i64::MAX)
    }
}

impl ObjectShape {
    /// Whether the keys here are data (a map) rather than field names.
    fn is_map(&self) -> bool {
        if self.overflow.is_some() || self.data_keys {
            return true;
        }
        if self.fields.len() <= MAP_MIN_KEYS || self.count < 2 {
            return false;
        }
        // Many keys, none common: ids or names used as keys.
        let most = self.fields.values().map(|f| f.count).max().unwrap_or(0);
        most * 2 < self.count
    }

    /// The map's value shape: every field's values together.
    fn map_values(&self) -> Shape {
        let mut values = Shape::default();
        for field in self.fields.values() {
            values.merge(field);
        }
        if let Some(overflow) = &self.overflow {
            values.merge(overflow);
        }
        values
    }

    /// Whether the field is required under `ratio`.
    fn required(&self, field: &Shape, ratio: f64) -> bool {
        self.count > 0 && (field.count as f64) >= ratio * (self.count as f64) - 1e-9
    }
}

/// Folds sampled values into shapes; see the module documentation.
#[derive(Debug, Clone, Default)]
pub struct Sampler {
    root: Shape,
}

impl Sampler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Folds one JSON value in.
    pub fn add(&mut self, value: &Value) {
        self.root.observe(value, 0, false);
    }

    /// Folds one payload in: JSON text (a leading byte order mark is
    /// ignored). Text that is not JSON is taken as a JSON string when
    /// `text_as_string` (record keys are often plain strings), else
    /// counted as not JSON; Schema Registry wire format is recognised and
    /// left out.
    pub fn add_payload(&mut self, payload: &[u8], text_as_string: bool) -> Added {
        let text = std::str::from_utf8(payload).ok();
        if let Some(text) = text {
            let body = text.strip_prefix('\u{FEFF}').unwrap_or(text);
            if let Ok(value) = serde_json::from_str::<Value>(body) {
                self.add(&value);
                return Added::Used;
            }
        }
        if payload.len() >= 5 && payload[0] == 0 {
            let id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
            return Added::SchemaEncoded(id);
        }
        match text {
            Some(text) if text_as_string => {
                self.add(&Value::String(text.to_string()));
                Added::Used
            }
            _ => Added::NotJson,
        }
    }

    /// Values folded in.
    pub fn samples(&self) -> u64 {
        self.root.count
    }

    /// The schema in `format`, with its report. Fails without samples, and
    /// for Protobuf when the values are not objects.
    pub fn infer(&self, format: InferFormat, opts: &InferOptions) -> Result<Inferred, InferError> {
        if self.root.count == 0 {
            return Err(InferError("no JSON values to infer a schema from".into()));
        }
        if !(0.0..=1.0).contains(&opts.required_ratio) {
            return Err(InferError(format!(
                "the required ratio must be between 0 and 1, not {}",
                opts.required_ratio
            )));
        }
        let mut notes = Vec::new();
        let schema = match format {
            InferFormat::JsonSchema => json_schema::write(&self.root, opts),
            InferFormat::Avro => avro::write(&self.root, opts, &mut notes)?,
            InferFormat::Protobuf => protobuf::write(&self.root, opts, &mut notes)?,
        };
        let mut report = InferReport {
            samples: self.root.count,
            notes,
            ..InferReport::default()
        };
        walk_report(&self.root, "$", opts, &mut report);
        Ok(Inferred {
            format,
            schema,
            report,
        })
    }
}

/// Fills the field list and conflicts, depth first in schema order.
fn walk_report(shape: &Shape, path: &str, opts: &InferOptions, report: &mut InferReport) {
    let kinds = shape.kinds();
    if kinds.len() > 1 {
        report.conflicts.push(Conflict {
            path: path.to_string(),
            types: kinds
                .iter()
                .map(|k| (k.name(), kind_count(shape, *k)))
                .collect(),
        });
    }
    if let Some(object) = &shape.object {
        if object.is_map() {
            let values = object.map_values();
            walk_report(&values, &format!("{path}.*"), opts, report);
        } else {
            for (name, field) in &object.fields {
                let field_path = child_path(path, name);
                let mut types: Vec<&'static str> = field.kinds().iter().map(|k| k.name()).collect();
                if field.nullable() {
                    types.push("null");
                }
                report.fields.push(FieldReport {
                    path: field_path.clone(),
                    types,
                    present: field.count,
                    objects: object.count,
                    ratio: ratio(field.count, object.count),
                    required: object.required(field, opts.required_ratio),
                    nullable: field.nullable(),
                    format: field.format(),
                    enum_values: field.enum_values(opts).map(|v| v.len()),
                });
                walk_report(field, &field_path, opts, report);
            }
        }
    }
    if let Some(array) = &shape.array {
        walk_report(&array.items, &format!("{path}[*]"), opts, report);
    }
}

fn kind_count(shape: &Shape, kind: Kind) -> u64 {
    match kind {
        Kind::Object => shape.object.as_ref().map_or(0, |o| o.count),
        Kind::Array => shape.array.as_ref().map_or(0, |a| a.count),
        Kind::String => shape.strings.as_ref().map_or(0, |s| s.count),
        Kind::Integer => shape.ints,
        Kind::Number => shape.ints + shape.floats,
        Kind::Boolean => shape.bools,
    }
}

fn ratio(n: u64, of: u64) -> f64 {
    if of == 0 {
        return 0.0;
    }
    // Four decimals are enough for a report.
    ((n as f64 / of as f64) * 10_000.0).round() / 10_000.0
}

/// `$.name`, or `$["odd key"]` for keys that are not plain names.
fn child_path(path: &str, name: &str) -> String {
    let plain = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
        && !name.starts_with(|c: char| c.is_ascii_digit());
    if plain {
        format!("{path}.{name}")
    } else {
        format!("{path}[{}]", Value::String(name.to_string()))
    }
}

/// Whether an object key reads as a field name rather than data: not a
/// number, id, hash, date or anything the PII masking would change.
fn field_like(key: &str) -> bool {
    use crate::codec::pii::{mask_text, MaskStrategy};
    let hex = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_hexdigit());
    !key.is_empty()
        && key.chars().count() <= 128
        && key
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-' || c == '.' || c == '$')
        && !key
            .chars()
            .all(|c| c.is_ascii_digit() || c == '-' || c == '.')
        && !is_uuid(key)
        && !(key.len() >= 16 && hex(key))
        && mask_text(key, MaskStrategy::Redact) == key
}

/// Keys whose values must not become enum values.
fn sensitive_key(key: &str) -> bool {
    use crate::codec::pii::{is_account_key, is_name_key, is_sensitive_key};
    is_sensitive_key(key) || is_account_key(key) || is_name_key(key)
}

/// Whether a string may be an enum value: short, single-line and not
/// something the masking would hide. Judged as a JSON string value, the
/// way record masking sees it: a string holding JSON is masked field by
/// field (`{"pin":"1234"}`), which free-text masking would let through.
fn enum_safe(value: &str) -> bool {
    use crate::codec::pii::{mask_json_value, MaskStrategy};
    if value.is_empty()
        || value.chars().count() > MAX_ENUM_VALUE_CHARS
        || value.chars().any(char::is_control)
    {
        return false;
    }
    let mut masked = Value::String(value.to_string());
    mask_json_value(&mut masked, MaskStrategy::Redact);
    masked.as_str() == Some(value)
}

/// The formats `s` matches, as [`fmt_bits`].
fn string_formats(s: &str) -> u8 {
    let mut bits = 0;
    if is_date_time(s) {
        bits |= fmt_bits::DATE_TIME;
    }
    if is_date(s) {
        bits |= fmt_bits::DATE;
    }
    if is_uuid(s) {
        bits |= fmt_bits::UUID;
    }
    if is_email(s) {
        bits |= fmt_bits::EMAIL;
    }
    if is_uri(s) {
        bits |= fmt_bits::URI;
    }
    bits
}

/// `YYYY-MM-DD` naming a real day.
fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let num = |r: std::ops::Range<usize>| -> Option<i32> {
        let part = s.get(r)?;
        part.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| part.parse().ok())
            .flatten()
    };
    match (num(0..4), num(5..7), num(8..10)) {
        (Some(y), Some(m), Some(d)) => {
            let (Ok(y), Ok(m), Ok(d)) = (i16::try_from(y), i8::try_from(m), i8::try_from(d)) else {
                return false;
            };
            jiff::civil::Date::new(y, m, d).is_ok()
        }
        _ => false,
    }
}

/// RFC 3339 date-time: `YYYY-MM-DDTHH:MM:SS[.fraction](Z|±HH:MM)`.
fn is_date_time(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 20 || !s.get(..10).is_some_and(is_date) || !matches!(b[10], b'T' | b't') {
        return false;
    }
    let time = &s[11..];
    let tb = time.as_bytes();
    let two = |i: usize, max: u8| -> bool {
        tb.len() > i + 1
            && tb[i].is_ascii_digit()
            && tb[i + 1].is_ascii_digit()
            && (tb[i] - b'0') * 10 + (tb[i + 1] - b'0') <= max
    };
    if !(two(0, 23) && tb.get(2) == Some(&b':') && two(3, 59) && tb.get(5) == Some(&b':'))
        || !two(6, 60)
    {
        return false;
    }
    let mut rest = &time[8..];
    if let Some(frac) = rest.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return false;
        }
        rest = &frac[digits..];
    }
    match rest {
        "Z" | "z" => true,
        offset => {
            let ob = offset.as_bytes();
            ob.len() == 6
                && matches!(ob[0], b'+' | b'-')
                && ob[1].is_ascii_digit()
                && ob[2].is_ascii_digit()
                && (ob[1] - b'0') * 10 + (ob[2] - b'0') <= 23
                && ob[3] == b':'
                && ob[4].is_ascii_digit()
                && ob[5].is_ascii_digit()
                && (ob[4] - b'0') * 10 + (ob[5] - b'0') <= 59
        }
    }
}

/// `8-4-4-4-12` hexadecimal digits.
fn is_uuid(s: &str) -> bool {
    let parts: Vec<&str> = s.split('-').collect();
    parts.len() == 5
        && parts
            .iter()
            .zip([8, 4, 4, 4, 12])
            .all(|(p, n)| p.len() == n && p.chars().all(|c| c.is_ascii_hexdigit()))
}

/// A plain address: one `@`, no spaces, a dotted domain of letters, digits
/// and hyphens.
fn is_email(s: &str) -> bool {
    let Some((local, domain)) = s.split_once('@') else {
        return false;
    };
    let local_ok = !local.is_empty()
        && local.len() <= 64
        && !local.starts_with('.')
        && !local.ends_with('.')
        && local
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "!#$%&'*+/=?^_`{|}~.-".contains(c));
    let labels: Vec<&str> = domain.split('.').collect();
    let domain_ok = labels.len() >= 2
        && labels.iter().all(|l| {
            !l.is_empty()
                && l.len() <= 63
                && !l.starts_with('-')
                && !l.ends_with('-')
                && l.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        })
        && labels
            .last()
            .is_some_and(|tld| tld.len() >= 2 && tld.chars().all(|c| c.is_ascii_alphabetic()));
    local_ok && domain_ok
}

/// An absolute URI with an authority: `scheme://rest`, no spaces.
fn is_uri(s: &str) -> bool {
    let Some((scheme, rest)) = s.split_once("://") else {
        return false;
    };
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || "+.-".contains(c))
        && !rest.is_empty()
        && !rest.starts_with('/')
        && !s.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// `[A-Za-z_][A-Za-z0-9_]*`: a name Avro and Protobuf accept.
fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `user-events.v2` -> `UserEventsV2`; a valid identifier, `fallback` when
/// nothing usable is left.
fn pascal_case(text: &str, fallback: &str) -> String {
    let mut out = String::new();
    for word in text.split(|c: char| !c.is_ascii_alphanumeric()) {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    if out.is_empty() {
        return fallback.to_string();
    }
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert_str(0, fallback);
    }
    out
}

/// A name not yet in `used` (adding `2`, `3`, ... to `base`), now taken.
fn unique_name(base: String, used: &mut std::collections::BTreeSet<String>) -> String {
    if used.insert(base.clone()) {
        return base;
    }
    let mut n = 2;
    loop {
        let candidate = format!("{base}{n}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        n += 1;
    }
}

/// Dotted identifiers, as an Avro namespace or Protobuf package.
fn valid_namespace(ns: &str) -> bool {
    !ns.is_empty() && ns.split('.').all(is_identifier)
}
