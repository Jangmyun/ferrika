//! Schema-less Protobuf decoding, like `protoc --decode_raw`: shows a
//! message's fields by number and wire type. Length-delimited fields are
//! shown as nested messages when they parse as one, else as text or bytes.

use serde_json::{Map, Value};

use crate::error::{KafkaError, KafkaResult};

/// Nested messages deeper than this are shown as bytes.
const MAX_DEPTH: usize = 32;

fn err(msg: &str) -> KafkaError {
    KafkaError::Serialization(format!("Not a Protobuf message: {msg}"))
}

/// Decodes `bytes` as one Protobuf message into `{"<field>": value}`;
/// repeated fields become arrays.
pub fn decode_raw(bytes: &[u8]) -> KafkaResult<Value> {
    decode_message(bytes, 0)
}

/// Skips the Confluent Protobuf message-index list (a zig-zag varint count,
/// then that many indexes; a single 0 byte for the first message type).
pub fn skip_message_indexes(bytes: &[u8]) -> KafkaResult<&[u8]> {
    let mut pos = 0;
    let count = zigzag(read_varint(bytes, &mut pos)?);
    for _ in 0..count.max(0) {
        read_varint(bytes, &mut pos)?;
    }
    Ok(&bytes[pos..])
}

/// The body of a group whose start tag (field `number`, wire type 3) was
/// just read at `pos`: the bytes up to its matching end-group tag, which
/// `pos` is moved past. Nested groups are matched without recursion.
pub(crate) fn group_body<'a>(
    bytes: &'a [u8],
    pos: &mut usize,
    number: u64,
) -> KafkaResult<&'a [u8]> {
    let start = *pos;
    let mut open = vec![number];
    loop {
        let tag_at = *pos;
        let tag = read_varint(bytes, pos).map_err(|_| err("group is not closed"))?;
        let (inner, wire) = (tag >> 3, tag & 7);
        match wire {
            0 => {
                read_varint(bytes, pos)?;
            }
            1 | 5 => {
                let size = if wire == 1 { 8 } else { 4 };
                *pos = pos
                    .checked_add(size)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| err("field ends early"))?;
            }
            2 => {
                let len = usize::try_from(read_varint(bytes, pos)?)
                    .map_err(|_| err("length too large"))?;
                *pos = pos
                    .checked_add(len)
                    .filter(|end| *end <= bytes.len())
                    .ok_or_else(|| err("length-delimited field ends early"))?;
            }
            3 => open.push(inner),
            4 => {
                if open.pop() != Some(inner) {
                    return Err(err("end-group tag does not match its start"));
                }
                if open.is_empty() {
                    return Ok(&bytes[start..tag_at]);
                }
            }
            other => return Err(err(&format!("unsupported wire type {other}"))),
        }
    }
}

fn zigzag(v: u64) -> i64 {
    (v >> 1) as i64 ^ -((v & 1) as i64)
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> KafkaResult<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*pos).ok_or_else(|| err("varint ends early"))?;
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(err("varint too long"))
}

fn decode_message(bytes: &[u8], depth: usize) -> KafkaResult<Value> {
    if depth > MAX_DEPTH {
        return Err(err("nested too deeply"));
    }
    let mut fields = Map::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let key = read_varint(bytes, &mut pos)?;
        let (number, wire) = (key >> 3, key & 7);
        if number == 0 {
            return Err(err("field number 0"));
        }
        let value = match wire {
            0 => Value::from(read_varint(bytes, &mut pos)?),
            1 => {
                let raw = bytes
                    .get(pos..pos + 8)
                    .ok_or_else(|| err("fixed64 ends early"))?;
                pos += 8;
                let mut a = [0u8; 8];
                a.copy_from_slice(raw);
                Value::from(u64::from_le_bytes(a))
            }
            2 => {
                let len = usize::try_from(read_varint(bytes, &mut pos)?)
                    .map_err(|_| err("length too large"))?;
                let raw = bytes
                    .get(pos..pos.checked_add(len).ok_or_else(|| err("length overflow"))?)
                    .ok_or_else(|| err("length-delimited field ends early"))?;
                pos += len;
                length_delimited(raw, depth)
            }
            5 => {
                let raw = bytes
                    .get(pos..pos + 4)
                    .ok_or_else(|| err("fixed32 ends early"))?;
                pos += 4;
                Value::from(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
            }
            // A group (proto2, deprecated): its fields up to the matching
            // end-group tag.
            3 => {
                let body = group_body(bytes, &mut pos, number)?;
                decode_message(body, depth + 1)
                    .unwrap_or_else(|_| Value::String(crate::model::format::to_hex(body)))
            }
            4 => return Err(err("end-group tag without a start")),
            other => return Err(err(&format!("unsupported wire type {other}"))),
        };
        let key = number.to_string();
        match fields.get_mut(&key) {
            Some(Value::Array(items)) => items.push(value),
            Some(existing) => {
                let first = existing.take();
                *existing = Value::Array(vec![first, value]);
            }
            None => {
                fields.insert(key, value);
            }
        }
    }
    Ok(Value::Object(fields))
}

/// Nested message if it parses as one (and is not plain text), else UTF-8
/// text, else hex bytes.
fn length_delimited(raw: &[u8], depth: usize) -> Value {
    let text = std::str::from_utf8(raw).ok();
    let printable = text.is_some_and(|t| t.chars().all(|c| !c.is_control() || c.is_whitespace()));
    if !raw.is_empty() && !printable {
        if let Ok(nested) = decode_message(raw, depth + 1) {
            return nested;
        }
    }
    match text {
        Some(t) if printable => Value::String(t.to_string()),
        _ => Value::String(crate::model::format::to_hex(raw)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_varints_strings_nested_and_repeated_fields() {
        // message { id: 150 (1), name: "hi" (2), child: { flag: 1 (1) } (3), tags: 1, 2 (4) }
        let bytes = [
            0x08, 0x96, 0x01, // 1: 150
            0x12, 0x02, b'h', b'i', // 2: "hi"
            0x1a, 0x02, 0x08, 0x01, // 3: {1: 1}
            0x20, 0x01, 0x20, 0x02, // 4: 1, 4: 2
            0x2d, 0x01, 0x00, 0x00, 0x00, // 5: fixed32 1
        ];
        let v = decode_raw(&bytes).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"1": 150, "2": "hi", "3": {"1": 1}, "4": [1, 2], "5": 1})
        );
        assert!(decode_raw(&[0x12, 0x05, b'a']).is_err());
        assert_eq!(
            skip_message_indexes(&[0x00, 0x08, 0x01]).unwrap(),
            &[0x08, 0x01]
        );
    }

    #[test]
    fn groups_decode_as_nested_messages_and_bad_ones_fail() {
        // 1: 7, then group 2 { 1: 1, group 3 { 1: 2 } }, then 4: 9
        let bytes = [
            0x08, 0x07, // 1: 7
            0x13, // start group 2
            0x08, 0x01, // 1: 1
            0x1b, 0x08, 0x02, 0x1c, // group 3 { 1: 2 }
            0x14, // end group 2
            0x20, 0x09, // 4: 9
        ];
        assert_eq!(
            decode_raw(&bytes).unwrap(),
            serde_json::json!({"1": 7, "2": {"1": 1, "3": {"1": 2}}, "4": 9})
        );
        // Not closed, closed by the wrong number, or an end without a start.
        assert!(decode_raw(&[0x13, 0x08, 0x01]).is_err());
        assert!(decode_raw(&[0x13, 0x08, 0x01, 0x1c]).is_err());
        assert!(decode_raw(&[0x14]).is_err());
        // Deeply nested groups do not recurse while they are matched.
        let mut deep = vec![0x0b; 100_000];
        deep.extend(vec![0x0c; 100_000]);
        assert!(decode_raw(&deep).is_ok());
    }
}
