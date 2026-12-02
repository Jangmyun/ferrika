//! Opt-in decoding of non-registry record formats.
use super::schema::{DecodeError, DecodedPayload};
use serde_json::{Map, Value};
use std::io::Cursor;

/// A format selected for a record key or value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Auto,
    Json,
    Msgpack,
    Xml,
    Text,
    Hex,
}

impl std::str::FromStr for Format {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "json" => Ok(Self::Json),
            "msgpack" => Ok(Self::Msgpack),
            "xml" => Ok(Self::Xml),
            "text" => Ok(Self::Text),
            "hex" => Ok(Self::Hex),
            _ => Err(format!("unknown format '{s}'")),
        }
    }
}

fn msgpack_value(v: rmpv::Value) -> Value {
    use rmpv::Value as M;
    match v {
        M::Nil => Value::Null,
        M::Boolean(b) => Value::Bool(b),
        M::Integer(n) => n
            .as_i64()
            .map(Value::from)
            .or_else(|| n.as_u64().map(Value::from))
            .unwrap_or(Value::Null),
        M::F32(n) => serde_json::Number::from_f64(n as f64)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        M::F64(n) => serde_json::Number::from_f64(n)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        M::String(s) => Value::String(
            s.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| String::from_utf8_lossy(s.as_bytes()).into_owned()),
        ),
        M::Binary(b) => Value::String(super::base64::encode(&b)),
        M::Array(a) => Value::Array(a.into_iter().map(msgpack_value).collect()),
        M::Map(m) => Value::Object(
            m.into_iter()
                .map(|(k, v)| {
                    let k = msgpack_value(k);
                    let key = match k {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    (key, msgpack_value(v))
                })
                .collect::<Map<_, _>>(),
        ),
        M::Ext(tag, data) => serde_json::json!({"type": tag, "data": super::base64::encode(&data)}),
    }
}
// rmpv accepts the reserved marker as nil. Walk markers first so it cannot
// accept malformed nested values; length-prefixed data may contain any byte.
fn validate_msgpack(bytes: &[u8]) -> Result<(), String> {
    fn read(bytes: &[u8], pos: &mut usize, n: usize) -> Result<u64, String> {
        let end = pos.checked_add(n).ok_or("MessagePack length overflow")?;
        let part = bytes.get(*pos..end).ok_or("truncated MessagePack")?;
        *pos = end;
        Ok(part.iter().fold(0_u64, |v, b| (v << 8) | u64::from(*b)))
    }
    fn skip(bytes: &[u8], pos: &mut usize, n: usize) -> Result<(), String> {
        let end = pos.checked_add(n).ok_or("MessagePack length overflow")?;
        if end > bytes.len() {
            return Err("truncated MessagePack".into());
        }
        *pos = end;
        Ok(())
    }
    fn value(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<(), String> {
        if depth > 64 {
            return Err("MessagePack nesting too deep".into());
        }
        let marker = read(bytes, pos, 1)? as u8;
        let mut count = 0_usize;
        let mut data = 0_usize;
        match marker {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => (),
            0xc1 => return Err("reserved MessagePack marker".into()),
            0x80..=0x8f => count = usize::from(marker & 15) * 2,
            0x90..=0x9f => count = usize::from(marker & 15),
            0xa0..=0xbf => data = usize::from(marker & 31),
            0xc4 | 0xd9 => data = read(bytes, pos, 1)? as usize,
            0xc5 | 0xda => data = read(bytes, pos, 2)? as usize,
            0xc6 | 0xdb => data = read(bytes, pos, 4)? as usize,
            0xc7..=0xc9 => {
                let n = 1 << (marker - 0xc7);
                data = (read(bytes, pos, n)? as usize)
                    .checked_add(1)
                    .ok_or("MessagePack length overflow")?;
            }
            0xca | 0xce | 0xd2 => data = 4,
            0xcb | 0xcf | 0xd3 => data = 8,
            0xcc | 0xd0 => data = 1,
            0xcd | 0xd1 => data = 2,
            0xd4..=0xd8 => data = 1 + (1 << (marker - 0xd4)),
            0xdc | 0xde => {
                count = read(bytes, pos, 2)? as usize;
                if marker == 0xde {
                    count *= 2;
                }
            }
            0xdd | 0xdf => {
                count = read(bytes, pos, 4)? as usize;
                if marker == 0xdf {
                    count = count.checked_mul(2).ok_or("MessagePack length overflow")?;
                }
            }
        }
        skip(bytes, pos, data)?;
        if count > bytes.len().saturating_sub(*pos) {
            return Err("truncated MessagePack".into());
        }
        for _ in 0..count {
            value(bytes, pos, depth + 1)?;
        }
        Ok(())
    }
    let mut pos = 0;
    value(bytes, &mut pos, 0)?;
    if pos != bytes.len() {
        return Err("trailing bytes after MessagePack value".into());
    }
    Ok(())
}

fn msgpack(bytes: &[u8]) -> Result<String, String> {
    validate_msgpack(bytes)?;
    let mut cursor = Cursor::new(bytes);
    let v = rmpv::decode::read_value_with_max_depth(&mut cursor, 64).map_err(|e| e.to_string())?;
    if cursor.position() != bytes.len() as u64 {
        return Err("trailing bytes after MessagePack value".into());
    }
    Ok(msgpack_value(v).to_string())
}
/// Valid JSON, kept as the original text.
fn json(bytes: &[u8]) -> Result<String, String> {
    serde_json::from_slice::<Value>(bytes).map_err(|e| e.to_string())?;
    String::from_utf8(bytes.to_vec()).map_err(|e| e.to_string())
}
/// Auto detection takes only a map or an array at the top level: a lone
/// integer, string or nil is one byte of any binary key and proves nothing.
fn is_container(bytes: &[u8]) -> bool {
    matches!(bytes.first(), Some(0x80..=0x9f | 0xdc..=0xdf))
}
fn is_plain_text(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|s| {
        s.chars()
            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
    })
}
fn xml(bytes: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    roxmltree::Document::parse(text).map_err(|e| e.to_string())?;
    Ok(text.to_string())
}
/// Indent element-only XML for display, retaining mixed content verbatim.
pub fn pretty_xml(text: &str) -> String {
    fn element(node: roxmltree::Node<'_, '_>, text: &str, depth: usize) -> String {
        let children: Vec<_> = node
            .children()
            .filter(|n| n.is_element() || n.is_comment() || n.is_pi())
            .collect();
        if children.is_empty()
            || node
                .children()
                .any(|n| n.is_text() && !n.text().unwrap_or_default().trim().is_empty())
        {
            return text[node.range()].to_string();
        }
        let start = node.range().start;
        let end = node.range().end;
        let mut out = text[start..children[0].range().start]
            .trim_end()
            .to_string();
        for child in &children {
            out.push('\n');
            out.push_str(&"  ".repeat(depth + 1));
            if child.is_element() {
                out.push_str(&element(*child, text, depth + 1));
            } else {
                out.push_str(&text[child.range()]);
            }
        }
        out.push('\n');
        out.push_str(&"  ".repeat(depth));
        out.push_str(text[children[children.len() - 1].range().end..end].trim_start());
        out
    }
    let Ok(doc) = roxmltree::Document::parse(text) else {
        return text.to_string();
    };
    let root = doc.root_element();
    format!(
        "{}{}{}",
        &text[..root.range().start],
        element(root, text, 0),
        &text[root.range().end..]
    )
}

/// Decode a non-registry format. Auto is intentionally conservative about text.
pub fn decode(format: Format, bytes: &[u8]) -> DecodedPayload {
    let (name, result) = match format {
        Format::Auto => {
            if json(bytes).is_ok() {
                ("json", json(bytes))
            } else if !is_plain_text(bytes) && is_container(bytes) && msgpack(bytes).is_ok() {
                ("msgpack", msgpack(bytes))
            } else if xml(bytes).is_ok() {
                ("xml", xml(bytes))
            } else if let (true, Ok(s)) = (is_plain_text(bytes), std::str::from_utf8(bytes)) {
                ("text", Ok(s.to_owned()))
            } else {
                ("hex", Ok(hex(bytes)))
            }
        }
        Format::Json => ("json", json(bytes)),
        Format::Msgpack => ("msgpack", msgpack(bytes)),
        Format::Xml => ("xml", xml(bytes)),
        Format::Text => (
            "text",
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|e| e.to_string()),
        ),
        Format::Hex => ("hex", Ok(hex(bytes))),
    };
    match result {
        Ok(text) => DecodedPayload {
            text,
            label: format!("format:{name}"),
            schema_ref: None,
            error: None,
        },
        Err(reason) => DecodedPayload {
            text: hex(bytes),
            label: format!("format:{name}"),
            schema_ref: None,
            error: Some(DecodeError {
                message: reason,
                poison: true,
            }),
        },
    }
}
/// Bounded representation of original bytes for failed decodes.
pub fn hex(bytes: &[u8]) -> String {
    let mut s = format!(
        "hex:{}",
        crate::model::format::to_hex(&bytes[..bytes.len().min(128)])
    );
    if bytes.len() > 128 {
        s.push_str("...");
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn auto_order_and_conservative_text() {
        for (bytes, format) in [
            (b"1".as_slice(), "json"),
            (b"hi", "text"),
            (b"", "text"),
            (b"a", "text"),
            (b"<a/>", "xml"),
            (&[0x81, 0xa1, b'a', 1], "msgpack"),
            (&[0xc1], "hex"),
            (&[0x01], "hex"),
            (&[0xc0], "hex"),
            (&[0xa1, b'a'], "hex"),
            (b"12 34", "text"),
            (b"3.14", "json"),
            (b"null", "json"),
            (b"\"x\"", "json"),
            (b"[1,2]", "json"),
            (
                b"	
", "text",
            ),
            (&[0x91, 0x01], "msgpack"),
            (&[0x91, 0x01, 0x02], "hex"),
            (&[0xff, 0xfe], "hex"),
        ] {
            assert_eq!(
                decode(Format::Auto, bytes).label,
                format!("format:{format}")
            );
        }
    }
    #[test]
    fn explicit_formats_and_failures() {
        assert_eq!(
            decode(Format::Msgpack, &[0x81, 0xa1, b'a', 1]).text,
            r#"{"a":1}"#
        );
        assert!(decode(Format::Msgpack, &[0x01, 0x02]).failed());
        assert!(decode(Format::Msgpack, &[0x91, 0xc1]).failed());
        assert!(!decode(Format::Msgpack, &[0xc4, 1, 0xc1]).failed());
        assert!(decode(Format::Xml, b"<a>").failed());
        assert!(!decode(Format::Xml, b"<a/>").failed());
        assert_eq!(
            pretty_xml("<a><b>1</b><c/></a>"),
            "<a>\n  <b>1</b>\n  <c/>\n</a>"
        );
        assert_eq!(pretty_xml("<a>x<b/>y</a>"), "<a>x<b/>y</a>");
        assert_eq!(decode(Format::Msgpack, &[0xc4, 1, 42]).text, "\"Kg==\"");
        assert_eq!(
            serde_json::from_str::<Value>(&decode(Format::Msgpack, &[0xd4, 2, 42]).text).unwrap(),
            serde_json::json!({"data":"Kg==", "type":2})
        );
        assert!(decode(Format::Json, b"x").failed());
    }
    #[test]
    fn hostile_msgpack_does_not_panic_or_allocate() {
        // Huge declared lengths with no data behind them.
        for bytes in [
            &[0xdd, 0xff, 0xff, 0xff, 0xff][..],
            &[0xdf, 0xff, 0xff, 0xff, 0xff],
            &[0xdb, 0xff, 0xff, 0xff, 0xff],
            &[0xc6, 0xff, 0xff, 0xff, 0xff, 1],
            &[0xc9, 0xff, 0xff, 0xff, 0xff, 1, 2],
            &[0xde, 0xff, 0xff],
            &[0xcb],
            &[],
        ] {
            assert!(decode(Format::Msgpack, bytes).failed());
            let auto = decode(Format::Auto, bytes);
            assert!(auto.label == "format:hex" || auto.label == "format:text");
        }
        // 100000 nested arrays.
        let deep = vec![0x91_u8; 100_000];
        assert!(decode(Format::Msgpack, &deep).failed());
        assert_eq!(decode(Format::Auto, &deep).label, "format:hex");
    }
    #[test]
    fn failure_hex_is_bounded_and_carries_the_reason() {
        let bytes = vec![0xc1_u8; 1000];
        let d = decode(Format::Msgpack, &bytes);
        assert!(d.failed() && d.hex_failure());
        assert!(d.text.starts_with("hex:") && d.text.ends_with("..."));
        assert!(d.text.len() < 300);
        assert!(d.error.unwrap().poison);
    }
    #[test]
    fn json_keeps_its_text_and_map_keys_stringify() {
        assert_eq!(
            decode(Format::Json, b"{ \"a\" : 1.0 }").text,
            "{ \"a\" : 1.0 }"
        );
        let d = decode(Format::Msgpack, &[0x81, 0x01, 0xa1, b'x']);
        assert_eq!(d.text, r#"{"1":"x"}"#);
    }
}
