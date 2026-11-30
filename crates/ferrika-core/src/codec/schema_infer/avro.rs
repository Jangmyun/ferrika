//! Avro schema from an inferred shape.
//!
//! Records are named after the topic and the field path, optional fields
//! are `["null", T]` unions with `default: null`, integers are `long`,
//! fractions `double`. Objects whose keys Avro cannot name, or whose keys
//! are data, become maps.

use std::collections::BTreeSet;

use serde_json::{json, Map, Value};

use super::{
    child_path, is_identifier, pascal_case, unique_name, valid_namespace, InferError, InferOptions,
    Kind, Shape,
};

pub(super) fn write(
    root: &Shape,
    opts: &InferOptions,
    notes: &mut Vec<String>,
) -> Result<String, InferError> {
    if let Some(ns) = &opts.namespace {
        if !valid_namespace(ns) {
            return Err(InferError(format!(
                "'{ns}' is not an Avro namespace (dotted names of letters, digits and _)"
            )));
        }
    }
    let mut writer = Writer {
        opts,
        used: BTreeSet::new(),
        notes,
    };
    let name = pascal_case(&opts.name, "Record");
    let mut schema = writer.type_of(root, root.nullable(), &name, "$");
    if let Some(ns) = &opts.namespace {
        add_namespace(&mut schema, ns);
    }
    serde_json::to_string_pretty(&schema)
        .map_err(|e| InferError(format!("cannot write the Avro schema: {e}")))
}

/// Puts the namespace on the top-level record (also inside a top-level
/// union); the nested records inherit it.
fn add_namespace(schema: &mut Value, ns: &str) {
    match schema {
        Value::Object(map) if map.get("type") == Some(&Value::from("record")) => {
            // Keep `type`, `name` first: rebuild with `namespace` after them.
            let mut out = Map::new();
            for (k, v) in std::mem::take(map) {
                let is_name = k == "name";
                out.insert(k, v);
                if is_name {
                    out.insert("namespace".into(), ns.into());
                }
            }
            *map = out;
        }
        Value::Array(members) => {
            if let Some(record) = members
                .iter_mut()
                .find(|m| m.get("type") == Some(&Value::from("record")))
            {
                add_namespace(record, ns);
            }
        }
        _ => {}
    }
}

struct Writer<'a> {
    opts: &'a InferOptions,
    used: BTreeSet<String>,
    notes: &'a mut Vec<String>,
}

impl Writer<'_> {
    /// The type of a place: its members, in a `["null", ...]` union when
    /// `nullable`.
    fn type_of(&mut self, shape: &Shape, nullable: bool, name: &str, path: &str) -> Value {
        if shape.deep > 0 {
            self.notes.push(format!(
                "{path}: nested too deep to follow; written as a string"
            ));
            return wrap(vec![json!("string")], nullable);
        }
        let kinds = shape.kinds();
        if kinds.is_empty() {
            if shape.count > 0 {
                self.notes
                    .push(format!("{path}: only null was seen; written as null"));
            }
            return json!("null");
        }
        let members = kinds
            .iter()
            .map(|kind| self.member(shape, *kind, name, path))
            .collect();
        wrap(members, nullable || shape.nullable())
    }

    fn member(&mut self, shape: &Shape, kind: Kind, name: &str, path: &str) -> Value {
        match kind {
            Kind::Object => self.object(shape, name, path),
            Kind::Array => {
                let Some(array) = &shape.array else {
                    return json!("null");
                };
                let items = if array.items.count == 0 {
                    self.notes.push(format!(
                        "{path}: only empty arrays were seen; items written as strings"
                    ));
                    json!("string")
                } else {
                    let item_path = format!("{path}[*]");
                    self.type_of(
                        &array.items,
                        array.items.nullable(),
                        &format!("{name}Item"),
                        &item_path,
                    )
                };
                json!({ "type": "array", "items": items })
            }
            Kind::String => self.string(shape, name, path),
            Kind::Integer => {
                if shape.beyond_i64() {
                    self.notes.push(format!(
                        "{path}: integers past the long range; written as double"
                    ));
                    json!("double")
                } else if self.opts.logical_types && shape.epoch_millis() {
                    json!({ "type": "long", "logicalType": "timestamp-millis" })
                } else {
                    json!("long")
                }
            }
            Kind::Number => json!("double"),
            Kind::Boolean => json!("boolean"),
        }
    }

    fn string(&mut self, shape: &Shape, name: &str, path: &str) -> Value {
        if let Some(symbols) = shape.enum_values(self.opts) {
            if symbols.iter().all(|s| is_identifier(s)) {
                let enum_name = unique_name(name.to_string(), &mut self.used);
                return json!({ "type": "enum", "name": enum_name, "symbols": symbols });
            }
            self.notes.push(format!(
                "{path}: enum values that are not Avro names; written as a string"
            ));
        }
        if self.opts.logical_types && shape.format() == Some("uuid") {
            return json!({ "type": "string", "logicalType": "uuid" });
        }
        json!("string")
    }

    fn object(&mut self, shape: &Shape, name: &str, path: &str) -> Value {
        let Some(object) = &shape.object else {
            return json!("null");
        };
        let bad_names: Vec<&String> = object.fields.keys().filter(|k| !is_identifier(k)).collect();
        if object.is_map() || !bad_names.is_empty() {
            if !object.is_map() {
                self.notes.push(format!(
                    "{path}: keys Avro cannot use as field names ({}); written as a map",
                    bad_names
                        .iter()
                        .take(3)
                        .map(|k| format!("'{k}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            let values = object.map_values();
            let values_type = if values.count == 0 {
                json!("string")
            } else {
                self.type_of(
                    &values,
                    values.nullable(),
                    &format!("{name}Value"),
                    &format!("{path}.*"),
                )
            };
            return json!({ "type": "map", "values": values_type });
        }
        let record_name = unique_name(name.to_string(), &mut self.used);
        let mut fields = Vec::new();
        for (field_name, field) in &object.fields {
            let required = object.required(field, self.opts.required_ratio);
            let optional = !required || field.nullable();
            let child_name = format!("{record_name}{}", pascal_case(field_name, "Field"));
            let field_type =
                self.type_of(field, optional, &child_name, &child_path(path, field_name));
            let mut entry = Map::new();
            entry.insert("name".into(), field_name.clone().into());
            let nullable_type = is_null_union(&field_type);
            entry.insert("type".into(), field_type);
            if optional && nullable_type {
                entry.insert("default".into(), Value::Null);
            }
            fields.push(Value::Object(entry));
        }
        json!({ "type": "record", "name": record_name, "fields": fields })
    }
}

/// `members` as one type: alone, or a union with `null` first (so that
/// `default: null` is valid).
fn wrap(members: Vec<Value>, nullable: bool) -> Value {
    if !nullable && members.len() == 1 {
        return members.into_iter().next().unwrap_or(Value::Null);
    }
    let mut union = Vec::with_capacity(members.len() + 1);
    if nullable {
        union.push(json!("null"));
    }
    union.extend(members);
    Value::Array(union)
}

/// A union whose first member is `null`, or `null` itself.
fn is_null_union(t: &Value) -> bool {
    match t {
        Value::String(s) => s == "null",
        Value::Array(members) => members.first() == Some(&json!("null")),
        _ => false,
    }
}
