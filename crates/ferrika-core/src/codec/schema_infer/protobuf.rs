//! Protobuf (proto3) message text from an inferred shape.
//!
//! Fields are numbered 1, 2, ... in name order. Optional scalars use
//! `optional` (explicit presence); objects become nested messages, objects
//! whose keys are data become `map<string, T>`, and places holding values of
//! several types use `google.protobuf.Value`. String enums stay strings.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use super::{
    child_path, is_identifier, pascal_case, unique_name, valid_namespace, InferError, InferOptions,
    Kind, ObjectShape, Shape,
};

const STRUCT_PROTO: &str = "google/protobuf/struct.proto";
const TIMESTAMP_PROTO: &str = "google/protobuf/timestamp.proto";
const VALUE: &str = "google.protobuf.Value";

pub(super) fn write(
    root: &Shape,
    opts: &InferOptions,
    notes: &mut Vec<String>,
) -> Result<String, InferError> {
    if let Some(ns) = &opts.namespace {
        if !valid_namespace(ns) {
            return Err(InferError(format!(
                "'{ns}' is not a Protobuf package (dotted names of letters, digits and _)"
            )));
        }
    }
    let object = match (&root.object, root.kinds().as_slice()) {
        (Some(object), [Kind::Object]) if !object.is_map() => object,
        _ => {
            return Err(InferError(
                "Protobuf needs every value to be a JSON object with field names; \
                 use --format json-schema or avro"
                    .into(),
            ))
        }
    };
    if let Some(bad) = object.fields.keys().find(|k| !is_identifier(k)) {
        return Err(InferError(format!(
            "the key '{bad}' cannot be a Protobuf field name; use --format json-schema"
        )));
    }
    let mut writer = Writer {
        opts,
        notes,
        imports: BTreeSet::new(),
    };
    let name = pascal_case(&opts.name, "Record");
    let message = writer.message(object, name, "$");
    let mut out = String::from("syntax = \"proto3\";\n");
    if let Some(ns) = &opts.namespace {
        let _ = write!(out, "\npackage {ns};\n");
    }
    if !writer.imports.is_empty() {
        out.push('\n');
        for import in &writer.imports {
            let _ = writeln!(out, "import \"{import}\";");
        }
    }
    out.push('\n');
    message.render(&mut out, 0);
    Ok(out)
}

struct Message {
    name: String,
    /// `(label and type, name)`, numbered in order.
    fields: Vec<(String, String)>,
    nested: Vec<Message>,
}

impl Message {
    fn render(&self, out: &mut String, depth: usize) {
        let pad = "  ".repeat(depth);
        let _ = writeln!(out, "{pad}message {} {{", self.name);
        for (i, (ty, name)) in self.fields.iter().enumerate() {
            let _ = writeln!(out, "{pad}  {ty} {name} = {};", i + 1);
        }
        for nested in &self.nested {
            out.push('\n');
            nested.render(out, depth + 1);
        }
        let _ = writeln!(out, "{pad}}}");
    }
}

struct Writer<'a> {
    opts: &'a InferOptions,
    notes: &'a mut Vec<String>,
    imports: BTreeSet<&'static str>,
}

/// Where a nested message goes: the enclosing message's list and the names
/// already used there.
struct Scope {
    nested: Vec<Message>,
    used: BTreeSet<String>,
}

impl Writer<'_> {
    fn message(&mut self, object: &ObjectShape, name: String, path: &str) -> Message {
        // Fields and nested types share one scope (`Customer Customer = 1;`
        // next to `message Customer` is a duplicate symbol), and every map
        // field brings an implicit nested `<FieldName>Entry` message: no
        // nested message may take any of these names.
        let mut used = BTreeSet::new();
        for field_name in object.fields.keys() {
            used.insert(field_name.clone());
            used.insert(format!("{}Entry", pascal_case(field_name, "")));
        }
        let mut scope = Scope {
            nested: Vec::new(),
            used,
        };
        let mut fields = Vec::new();
        for (field_name, field) in &object.fields {
            let optional = !object.required(field, self.opts.required_ratio) || field.nullable();
            let ty = self.field(
                field,
                optional,
                field_name,
                &child_path(path, field_name),
                &mut scope,
            );
            fields.push((ty, field_name.clone()));
        }
        Message {
            name,
            fields,
            nested: scope.nested,
        }
    }

    fn value_type(&mut self, path: &str, why: &str) -> String {
        self.imports.insert(STRUCT_PROTO);
        self.notes
            .push(format!("{path}: {why}; written as {VALUE}"));
        VALUE.to_string()
    }

    /// The label and type of a field.
    fn field(
        &mut self,
        shape: &Shape,
        optional: bool,
        field_name: &str,
        path: &str,
        scope: &mut Scope,
    ) -> String {
        if !matches!(shape.kinds().as_slice(), [Kind::Array]) {
            return match self.element(shape, field_name, path, scope) {
                Element::Scalar(ty) if optional => format!("optional {ty}"),
                Element::Scalar(ty) | Element::Message(ty) | Element::Map(ty) => ty,
            };
        }
        let Some(array) = &shape.array else {
            return self.value_type(path, "no type");
        };
        let items = &array.items;
        let item_path = format!("{path}[*]");
        if items.count == 0 {
            self.notes.push(format!(
                "{path}: only empty arrays were seen; items written as strings"
            ));
            return "repeated string".to_string();
        }
        if items.nullable() {
            self.notes.push(format!(
                "{item_path}: Protobuf lists cannot hold null; the nulls are not represented"
            ));
        }
        if matches!(items.kinds().as_slice(), [Kind::Array]) {
            let ty = self.value_type(&item_path, "lists of lists");
            return format!("repeated {ty}");
        }
        match self.element(items, &format!("{field_name}_item"), &item_path, scope) {
            Element::Scalar(ty) | Element::Message(ty) => format!("repeated {ty}"),
            Element::Map(_) => {
                self.imports.insert(STRUCT_PROTO);
                "repeated google.protobuf.Struct".to_string()
            }
        }
    }

    /// The type of one value that is not a list.
    fn element(
        &mut self,
        shape: &Shape,
        field_name: &str,
        path: &str,
        scope: &mut Scope,
    ) -> Element {
        if shape.deep > 0 {
            return Element::Message(self.value_type(path, "nested too deep to follow"));
        }
        let kinds = shape.kinds();
        let kind = match kinds.as_slice() {
            [] => return Element::Message(self.value_type(path, "only null was seen")),
            [one] => *one,
            _ => return Element::Message(self.value_type(path, "values of several types")),
        };
        match kind {
            Kind::Object => {
                let Some(object) = &shape.object else {
                    return Element::Message(self.value_type(path, "no type"));
                };
                let bad = object.fields.keys().any(|k| !is_identifier(k));
                if object.is_map() || bad {
                    if !object.is_map() {
                        self.notes.push(format!(
                            "{path}: keys Protobuf cannot use as field names; written as a map"
                        ));
                    }
                    let values = object.map_values();
                    let value_path = format!("{path}.*");
                    let value_type = if values.count == 0 {
                        "string".to_string()
                    } else if values.nullable()
                        || !matches!(
                            values.kinds().as_slice(),
                            [Kind::Object
                                | Kind::String
                                | Kind::Integer
                                | Kind::Number
                                | Kind::Boolean]
                        )
                    {
                        self.value_type(&value_path, "map values of no single type")
                    } else {
                        match self.element(
                            &values,
                            &format!("{field_name}_value"),
                            &value_path,
                            scope,
                        ) {
                            Element::Scalar(ty) | Element::Message(ty) => ty,
                            Element::Map(_) => self.value_type(&value_path, "maps of maps"),
                        }
                    };
                    return Element::Map(format!("map<string, {value_type}>"));
                }
                let name = unique_name(pascal_case(field_name, "Message"), &mut scope.used);
                let message = self.message(object, name.clone(), path);
                scope.nested.push(message);
                Element::Message(name)
            }
            Kind::Array => Element::Message(self.value_type(path, "lists inside lists or maps")),
            Kind::String => {
                if self.opts.logical_types && shape.format() == Some("date-time") {
                    self.imports.insert(TIMESTAMP_PROTO);
                    Element::Message("google.protobuf.Timestamp".to_string())
                } else {
                    Element::Scalar("string".to_string())
                }
            }
            Kind::Integer => {
                if shape.beyond_i64() {
                    if shape.int_min >= 0 {
                        Element::Scalar("uint64".to_string())
                    } else {
                        self.notes.push(format!(
                            "{path}: integers past the int64 range; written as double"
                        ));
                        Element::Scalar("double".to_string())
                    }
                } else {
                    Element::Scalar("int64".to_string())
                }
            }
            Kind::Number => Element::Scalar("double".to_string()),
            Kind::Boolean => Element::Scalar("bool".to_string()),
        }
    }
}

/// One value's type: a scalar (may be `optional`), a message (has presence
/// already) or a map (cannot be repeated).
enum Element {
    Scalar(String),
    Message(String),
    Map(String),
}
