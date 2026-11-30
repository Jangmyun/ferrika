//! JSON Schema (draft 2020-12) from an inferred shape.

use serde_json::{json, Map, Value};

use super::{InferOptions, Kind, Shape};

const DIALECT: &str = "https://json-schema.org/draft/2020-12/schema";

/// The schema document, pretty-printed.
pub(super) fn write(root: &Shape, opts: &InferOptions) -> String {
    let mut doc = Map::new();
    doc.insert("$schema".into(), DIALECT.into());
    doc.insert("title".into(), opts.name.clone().into());
    if let Value::Object(body) = schema(root, opts) {
        doc.extend(body);
    }
    serde_json::to_string_pretty(&Value::Object(doc)).unwrap_or_default()
}

/// The schema of one place. Several types share one schema object: each
/// keyword (`properties`, `items`, `format`) only applies to its own type.
fn schema(shape: &Shape, opts: &InferOptions) -> Value {
    let kinds = shape.kinds();
    let mut types: Vec<&str> = kinds.iter().map(|k| k.name()).collect();
    if shape.nullable() {
        types.push("null");
    }
    let mut out = Map::new();
    // Nothing known (too deep, or only empty arrays' items): any value.
    if types.is_empty() || shape.deep > 0 {
        return Value::Object(out);
    }
    out.insert(
        "type".into(),
        match types.as_slice() {
            [one] => (*one).into(),
            many => json!(many),
        },
    );
    if kinds.contains(&Kind::Object) {
        if let Some(object) = &shape.object {
            if object.is_map() {
                out.insert(
                    "additionalProperties".into(),
                    schema(&object.map_values(), opts),
                );
            } else {
                let mut properties = Map::new();
                let mut required = Vec::new();
                for (name, field) in &object.fields {
                    properties.insert(name.clone(), schema(field, opts));
                    if object.required(field, opts.required_ratio) {
                        required.push(Value::String(name.clone()));
                    }
                }
                out.insert("properties".into(), Value::Object(properties));
                if !required.is_empty() {
                    out.insert("required".into(), Value::Array(required));
                }
                if !opts.additional_properties {
                    out.insert("additionalProperties".into(), false.into());
                }
            }
        }
    }
    if let Some(array) = &shape.array {
        if array.items.count > 0 {
            out.insert("items".into(), schema(&array.items, opts));
        }
    }
    if let Some(format) = shape.format() {
        out.insert("format".into(), format.into());
    }
    if let Some(values) = shape.enum_values(opts) {
        let mut values: Vec<Value> = values.into_iter().map(Value::String).collect();
        // `enum` restricts every type: null must be listed to stay allowed.
        if shape.nullable() {
            values.push(Value::Null);
        }
        out.insert("enum".into(), Value::Array(values));
    }
    Value::Object(out)
}
