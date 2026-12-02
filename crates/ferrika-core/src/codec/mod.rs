//! Encodings, record formats and PII masking. No I/O.

pub mod avro;
pub mod base64;
pub mod expr_complete;
pub mod field_infer;
pub mod formats;
pub mod json_schema;
pub mod pii;
pub mod proto_local;
pub mod proto_schema;
pub mod protobuf;
pub mod schema;
pub mod schema_compat;
pub mod schema_fields;
pub mod schema_infer;
