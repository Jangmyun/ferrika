//! Reads a compiled `FileDescriptorSet` (`protoc --include_imports
//! --descriptor_set_out=set.pb`, `buf build -o set.pb`) into the model the
//! `.proto` parser builds, with no protobuf library: a descriptor set is
//! itself a protobuf message (`google/protobuf/descriptor.proto`).
//!
//! Read: files (name, package, dependencies, messages, enums), messages
//! (fields, nested messages and enums, `oneof`s, map entries), fields (name,
//! number, label, type, type name, `oneof` index, proto3 `optional`) and
//! enum values. Everything else (options, services, extensions, source
//! info) is skipped.

use std::collections::HashMap;

use super::{
    err, join, qualify, read_field, read_varint, FieldDef, FieldType, MessageDef, ProtoSchema, Raw,
    MAX_PARSE_DEPTH,
};
use crate::error::KafkaResult;

// Field numbers in google/protobuf/descriptor.proto.
const SET_FILE: u64 = 1;
const FILE_NAME: u64 = 1;
const FILE_PACKAGE: u64 = 2;
const FILE_DEPENDENCY: u64 = 3;
const FILE_MESSAGE: u64 = 4;
const FILE_ENUM: u64 = 5;
const MESSAGE_NAME: u64 = 1;
const MESSAGE_FIELD: u64 = 2;
const MESSAGE_NESTED: u64 = 3;
const MESSAGE_ENUM: u64 = 4;
const MESSAGE_OPTIONS: u64 = 7;
const MESSAGE_ONEOF: u64 = 8;
const OPTIONS_MAP_ENTRY: u64 = 7;
const FIELD_NAME: u64 = 1;
const FIELD_NUMBER: u64 = 3;
const FIELD_LABEL: u64 = 4;
const FIELD_TYPE: u64 = 5;
const FIELD_TYPE_NAME: u64 = 6;
const FIELD_ONEOF_INDEX: u64 = 9;
const FIELD_PROTO3_OPTIONAL: u64 = 17;
const LABEL_REPEATED: u64 = 3;
const TYPE_GROUP: u64 = 10;
const TYPE_MESSAGE: u64 = 11;
const TYPE_ENUM: u64 = 14;
const ENUM_NAME: u64 = 1;
const ENUM_VALUE: u64 = 2;
const VALUE_NAME: u64 = 1;
const VALUE_NUMBER: u64 = 2;

/// The fields of one encoded message, in order.
fn fields(bytes: &[u8]) -> KafkaResult<Vec<(u64, Raw<'_>)>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let raw = read_field(bytes, &mut pos, tag)?;
        out.push((tag >> 3, raw));
    }
    Ok(out)
}

fn text(raw: &Raw<'_>) -> KafkaResult<String> {
    match raw {
        Raw::Bytes(b) => {
            String::from_utf8(b.to_vec()).map_err(|_| err("descriptor: a name is not UTF-8"))
        }
        _ => Err(err("descriptor: expected a string")),
    }
}

/// The name of a scalar `FieldDescriptorProto.Type`, as `.proto` writes it.
fn scalar_name(ty: u64) -> Option<&'static str> {
    Some(match ty {
        1 => "double",
        2 => "float",
        3 => "int64",
        4 => "uint64",
        5 => "int32",
        6 => "fixed64",
        7 => "fixed32",
        8 => "bool",
        9 => "string",
        12 => "bytes",
        13 => "uint32",
        15 => "sfixed32",
        16 => "sfixed64",
        17 => "sint32",
        18 => "sint64",
        _ => return None,
    })
}

/// Every file of a `FileDescriptorSet`, with its name.
pub(super) fn parse_set(bytes: &[u8]) -> KafkaResult<Vec<(String, ProtoSchema)>> {
    let mut files = Vec::new();
    for (number, raw) in fields(bytes).map_err(|e| err(format!("not a descriptor set: {e}")))? {
        match (number, raw) {
            (SET_FILE, Raw::Bytes(file)) => files.push(parse_file(file)?),
            _ => return Err(err("not a descriptor set: unexpected field")),
        }
    }
    if files.is_empty() {
        return Err(err("the descriptor set holds no files"));
    }
    Ok(files)
}

fn parse_file(bytes: &[u8]) -> KafkaResult<(String, ProtoSchema)> {
    let mut name = String::new();
    let mut builder = Builder::default();
    let (mut messages, mut enums) = (Vec::new(), Vec::new());
    for (number, raw) in fields(bytes)? {
        match (number, raw) {
            (FILE_NAME, raw) => name = text(&raw)?,
            (FILE_PACKAGE, raw) => builder.schema.package = text(&raw)?,
            (FILE_DEPENDENCY, raw) => builder.schema.imports.push(text(&raw)?),
            (FILE_MESSAGE, Raw::Bytes(m)) => messages.push(m),
            (FILE_ENUM, Raw::Bytes(e)) => enums.push(e),
            _ => {}
        }
    }
    for e in enums {
        builder.add_enum("", e)?;
    }
    for m in messages {
        if let Some(index) = builder.add_message("", m)? {
            builder.schema.top.push(index);
        }
    }
    let mut schema = builder.schema;
    qualify(&mut schema);
    Ok((name, schema))
}

#[derive(Default)]
struct Builder {
    schema: ProtoSchema,
    depth: usize,
}

/// A field as the descriptor states it.
struct RawField {
    name: String,
    number: u64,
    repeated: bool,
    ty: u64,
    type_name: String,
    oneof_index: Option<usize>,
    proto3_optional: bool,
}

fn raw_field(bytes: &[u8]) -> KafkaResult<RawField> {
    let mut field = RawField {
        name: String::new(),
        number: 0,
        repeated: false,
        ty: 0,
        type_name: String::new(),
        oneof_index: None,
        proto3_optional: false,
    };
    for (number, raw) in fields(bytes)? {
        match (number, raw) {
            (FIELD_NAME, raw) => field.name = text(&raw)?,
            (FIELD_NUMBER, Raw::Varint(v)) => field.number = v,
            (FIELD_LABEL, Raw::Varint(v)) => field.repeated = v == LABEL_REPEATED,
            (FIELD_TYPE, Raw::Varint(v)) => field.ty = v,
            (FIELD_TYPE_NAME, raw) => field.type_name = text(&raw)?,
            (FIELD_ONEOF_INDEX, Raw::Varint(v)) => field.oneof_index = usize::try_from(v).ok(),
            (FIELD_PROTO3_OPTIONAL, Raw::Varint(v)) => field.proto3_optional = v != 0,
            _ => {}
        }
    }
    Ok(field)
}

/// The type as `.proto` text writes it: a scalar name, or the fully
/// qualified `.pkg.Type` of a message or enum.
fn type_text(field: &RawField) -> String {
    match field.ty {
        TYPE_GROUP | TYPE_MESSAGE | TYPE_ENUM => field.type_name.clone(),
        ty => scalar_name(ty).unwrap_or_default().to_string(),
    }
}

impl Builder {
    /// Adds a message and what it nests; `None` for a map entry, which
    /// becomes the `map<K, V>` type of the field that uses it instead.
    fn add_message(&mut self, scope: &str, bytes: &[u8]) -> KafkaResult<Option<usize>> {
        if self.depth >= MAX_PARSE_DEPTH {
            return Err(err(format!(
                "descriptor: messages nested deeper than {MAX_PARSE_DEPTH} levels in {scope}"
            )));
        }
        self.depth += 1;
        let result = self.add_message_inner(scope, bytes);
        self.depth -= 1;
        result
    }

    fn add_message_inner(&mut self, scope: &str, bytes: &[u8]) -> KafkaResult<Option<usize>> {
        let parts = fields(bytes)?;
        let mut name = String::new();
        let mut map_entry = false;
        let mut oneofs = Vec::new();
        for (number, raw) in &parts {
            match (*number, raw) {
                (MESSAGE_NAME, raw) => name = text(raw)?,
                (MESSAGE_OPTIONS, Raw::Bytes(options)) => {
                    map_entry = fields(options)?.iter().any(|(n, raw)| {
                        *n == OPTIONS_MAP_ENTRY && matches!(raw, Raw::Varint(v) if *v != 0)
                    });
                }
                (MESSAGE_ONEOF, Raw::Bytes(oneof)) => {
                    let mut oneof_name = String::new();
                    for (n, raw) in fields(oneof)? {
                        if n == 1 {
                            oneof_name = text(&raw)?;
                        }
                    }
                    oneofs.push(oneof_name);
                }
                _ => {}
            }
        }
        if map_entry {
            return Ok(None);
        }
        let full_name = join(scope, &name);
        let index = self.schema.messages.len();
        self.schema.messages.push(MessageDef {
            qualified: String::new(),
            full_name: full_name.clone(),
            fields: Vec::new(),
            nested: Vec::new(),
        });
        // Map entries by their short name: (key type, value type).
        let mut entries: HashMap<String, (String, String)> = HashMap::new();
        for (number, raw) in &parts {
            match (*number, raw) {
                (MESSAGE_NESTED, Raw::Bytes(nested)) => {
                    if let Some(entry) = map_entry_types(nested)? {
                        entries.insert(entry.0, (entry.1, entry.2));
                    } else if let Some(child) = self.add_message(&full_name, nested)? {
                        self.schema.messages[index].nested.push(child);
                    }
                }
                (MESSAGE_ENUM, Raw::Bytes(e)) => self.add_enum(&full_name, e)?,
                _ => {}
            }
        }
        for (number, raw) in &parts {
            let (MESSAGE_FIELD, Raw::Bytes(field)) = (*number, raw) else {
                continue;
            };
            let field = raw_field(field)?;
            // A map field is a repeated field of the nested `XxxEntry` message.
            let entry = (field.ty == TYPE_MESSAGE)
                .then(|| field.type_name.rsplit('.').next())
                .flatten()
                .and_then(|short| entries.get(short));
            let oneof = field
                .oneof_index
                .filter(|_| !field.proto3_optional)
                .and_then(|i| oneofs.get(i).cloned());
            self.schema.messages[index].fields.push(FieldDef {
                name: field.name.clone(),
                number: field.number,
                repeated: field.repeated,
                type_name: type_text(&field),
                map_types: entry.cloned(),
                ty: FieldType::Unknown,
                oneof,
                group: field.ty == TYPE_GROUP,
            });
        }
        Ok(Some(index))
    }

    fn add_enum(&mut self, scope: &str, bytes: &[u8]) -> KafkaResult<()> {
        let mut name = String::new();
        let mut values = HashMap::new();
        for (number, raw) in fields(bytes)? {
            match (number, raw) {
                (ENUM_NAME, raw) => name = text(&raw)?,
                (ENUM_VALUE, Raw::Bytes(value)) => {
                    let (mut value_name, mut value_number) = (String::new(), 0i64);
                    for (n, raw) in fields(value)? {
                        match (n, raw) {
                            (VALUE_NAME, raw) => value_name = text(&raw)?,
                            // int32 on the wire: negative numbers take 10 bytes.
                            (VALUE_NUMBER, Raw::Varint(v)) => value_number = i64::from(v as i32),
                            _ => {}
                        }
                    }
                    // With `allow_alias`, the first name is the one shown.
                    values.entry(value_number).or_insert(value_name);
                }
                _ => {}
            }
        }
        self.schema.enums.insert(join(scope, &name), values);
        Ok(())
    }
}

/// `(entry name, key type, value type)` when `bytes` is a map entry message.
fn map_entry_types(bytes: &[u8]) -> KafkaResult<Option<(String, String, String)>> {
    let parts = fields(bytes)?;
    let is_entry = parts.iter().any(|(n, raw)| match (*n, raw) {
        (MESSAGE_OPTIONS, Raw::Bytes(options)) => fields(options).is_ok_and(|o| {
            o.iter()
                .any(|(n, raw)| *n == OPTIONS_MAP_ENTRY && matches!(raw, Raw::Varint(v) if *v != 0))
        }),
        _ => false,
    });
    if !is_entry {
        return Ok(None);
    }
    let (mut name, mut key, mut value) = (String::new(), String::new(), String::new());
    for (number, raw) in parts {
        match (number, raw) {
            (MESSAGE_NAME, raw) => name = text(&raw)?,
            (MESSAGE_FIELD, Raw::Bytes(field)) => {
                let field = raw_field(field)?;
                match field.number {
                    1 => key = type_text(&field),
                    2 => value = type_text(&field),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    Ok(Some((name, key, value)))
}
