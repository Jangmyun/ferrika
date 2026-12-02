//! Shared record column expressions and ordering.
use super::expr::{compare_values, EvalError, Expr, RecordView, ValueExpr};
use serde_json::Value;
use std::cmp::Ordering;

/// A compiled column and its output name.
#[derive(Debug, Clone)]
pub struct Column {
    pub header: String,
    pub expression: String,
    value: ValueExpr,
}

/// Columns in display order. Input record views must contain the values visible
/// to the caller (including any policy-required masking).
#[derive(Debug, Clone)]
pub struct Columns(pub Vec<Column>);

impl Columns {
    /// Parse comma-separated expressions with optional `as` aliases.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut columns = Vec::new();
        for (start, part) in split(text)? {
            let part = part.trim();
            if part.is_empty() {
                return Err(format!("empty column at byte {start}"));
            }
            let (tokens, error) = super::expr::lex(part, super::expr::LexMode::Strict);
            if let Some(e) = error {
                return Err(format!("column at byte {start}: {e}"));
            }
            let mut depth = 0;
            let mut alias = None;
            for token in &tokens {
                match &token.token {
                    super::expr::Token::LParen | super::expr::Token::LBracket => depth += 1,
                    super::expr::Token::RParen | super::expr::Token::RBracket => depth -= 1,
                    super::expr::Token::Ident(word)
                        if depth == 0
                            && word.eq_ignore_ascii_case("as")
                            && part[..token.span.start].ends_with(char::is_whitespace)
                            && part[token.span.end..].starts_with(char::is_whitespace) =>
                    {
                        alias = Some(token.span.clone())
                    }
                    _ => {}
                }
            }
            let (expression, header) = if let Some(span) = alias {
                let name_text = part[span.end..].trim();
                let (alias_tokens, error) =
                    super::expr::lex(name_text, super::expr::LexMode::Strict);
                let name = match (alias_tokens.as_slice(), error) {
                    ([token], None) => match &token.token {
                        super::expr::Token::Ident(name) | super::expr::Token::Str(name)
                            if !name.is_empty() =>
                        {
                            name.clone()
                        }
                        _ => return Err(format!("invalid alias at byte {}", start + span.end)),
                    },
                    _ => return Err(format!("invalid alias at byte {}", start + span.end)),
                };
                (part[..span.start].trim(), name)
            } else {
                (part, part.to_string())
            };
            let value = Expr::parse_value(expression)
                .map_err(|e| format!("column at byte {start}: {e}"))?;
            if columns.iter().any(|c: &Column| c.header == header) {
                return Err(format!("duplicate column '{header}' at byte {start}"));
            }
            columns.push(Column {
                header,
                expression: expression.to_string(),
                value,
            });
        }
        Ok(Self(columns))
    }

    /// Evaluate every column independently, preserving missing values and errors.
    /// A cell is `Ok(None)` when the record lacks the value and `Err` when the
    /// expression cannot be computed; [`Self::evaluate`] reports both as `None`.
    pub fn try_evaluate(
        &self,
        record: &RecordView,
        now: i64,
    ) -> Vec<Result<Option<Value>, EvalError>> {
        let parsed = record.value.and_then(|v| serde_json::from_str(v).ok());
        self.0
            .iter()
            .map(|c| c.value.try_eval(record, parsed.as_ref(), now))
            .collect()
    }

    /// Evaluate every column; a missing value or an error is `None`.
    pub fn evaluate(&self, record: &RecordView, now: i64) -> Vec<Option<Value>> {
        let parsed = record.value.and_then(|v| serde_json::from_str(v).ok());
        self.0
            .iter()
            .map(|c| c.value.eval(record, parsed.as_ref(), now))
            .collect()
    }
    pub fn object(&self, values: &[Option<Value>]) -> Value {
        self.0
            .iter()
            .zip(values)
            .map(|(c, v)| (c.header.clone(), v.clone().unwrap_or(Value::Null)))
            .collect::<serde_json::Map<_, _>>()
            .into()
    }
    /// Parse a comma-separated list of column headers or expressions with optional :asc/:desc.
    pub fn sort_spec(&self, text: &str) -> Result<Vec<(usize, bool)>, String> {
        split(text)?
            .into_iter()
            .map(|(pos, part)| {
                let part = part.trim();
                let (name, desc) = match part.rsplit_once(':') {
                    Some((name, direction)) if direction.eq_ignore_ascii_case("desc") => {
                        (name.trim(), true)
                    }
                    Some((name, direction)) if direction.eq_ignore_ascii_case("asc") => {
                        (name.trim(), false)
                    }
                    _ => (part, false),
                };
                let index = self
                    .0
                    .iter()
                    .position(|c| c.header == name || c.expression == name)
                    .ok_or_else(|| format!("unknown sort column '{name}' at byte {pos}"))?;
                Ok((index, desc))
            })
            .collect()
    }
}

/// Compare evaluated columns; missing values always sort last.
pub fn compare_rows(a: &[Option<Value>], b: &[Option<Value>], sort: &[(usize, bool)]) -> Ordering {
    for &(index, desc) in sort {
        let order = match (
            a.get(index).and_then(Option::as_ref),
            b.get(index).and_then(Option::as_ref),
        ) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) => {
                if desc {
                    compare_values(a, b).reverse()
                } else {
                    compare_values(a, b)
                }
            }
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    Ordering::Equal
}

fn split(text: &str) -> Result<Vec<(usize, &str)>, String> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut depth = 0i32;
    let mut quote = None;
    let mut escaped = false;
    for (i, ch) in text.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '\'' | '"' => quote = Some(ch),
            '(' | '[' => depth += 1,
            ')' | ']' => {
                depth -= 1;
                if depth < 0 {
                    return Err(format!("unexpected '{ch}' at byte {i}"));
                }
            }
            ',' if depth == 0 => {
                parts.push((start, &text[start..i]));
                start = i + 1;
            }
            _ => {}
        }
    }
    if quote.is_some() || depth != 0 {
        return Err(format!("unclosed expression at byte {}", text.len()));
    }
    parts.push((start, &text[start..]));
    Ok(parts)
}

/// Propose frequent leaf paths from the already-visible sampled records.
pub fn propose(records: &[crate::model::cluster::SampleMessage], limit: usize) -> Vec<String> {
    let catalog = crate::codec::field_infer::infer(records.iter(), &Default::default());
    let mut leaves = catalog
        .entries
        .iter()
        .filter(|entry| {
            !entry
                .steps
                .contains(&crate::codec::schema_fields::PathStep::AnyKey)
                && !catalog.entries.iter().any(|other| {
                    other.steps.len() > entry.steps.len() && other.steps.starts_with(&entry.steps)
                })
        })
        .collect::<Vec<_>>();
    leaves.sort_by(|a, b| {
        b.seen.cmp(&a.seen).then_with(|| {
            crate::codec::schema_fields::render_path(&a.steps)
                .cmp(&crate::codec::schema_fields::render_path(&b.steps))
        })
    });
    leaves
        .into_iter()
        .take(limit)
        .map(|e| crate::codec::schema_fields::render_path(&e.steps))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proposes_frequent_leaf_paths() {
        use crate::model::cluster::SampleMessage;
        let sample = |payload: &str| SampleMessage {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            key: None,
            payload: payload.into(),
            timestamp_ms: 0,
            headers: vec![],
            raw: None,
            schema: None,
            schema_ref: None,
        };
        let records = vec![sample(r#"{"a":{"b":1},"z":3}"#), sample(r#"{"a":{"b":2}}"#)];
        assert_eq!(propose(&records, 2), ["$.a.b", "$.z"]);
    }
    #[test]
    fn reports_errors_per_cell() {
        let columns = Columns::parse("$.missing, 1 / 0, 42").unwrap();
        let record = RecordView {
            detected_format: None,
            key: None,
            value: Some("{}"),
            headers: &[],
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        let cells = columns.try_evaluate(&record, 0);
        assert_eq!(cells[0], Ok(None));
        assert_eq!(
            cells[1].as_ref().unwrap_err().to_string(),
            "division by zero"
        );
        assert_eq!(cells[2], Ok(Some(Value::from(42))));
    }

    #[test]
    fn quoted_alias_and_missing() {
        let columns = Columns::parse(r#"$.as as "my field", $.missing"#).unwrap();
        let r = RecordView {
            detected_format: None,
            key: None,
            value: Some(r#"{"as":1}"#),
            headers: &[],
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        let values = columns.evaluate(&r, 0);
        assert_eq!(
            columns.object(&values),
            serde_json::json!({"my field": 1, "$.missing": null})
        );
    }
    #[test]
    fn sorts_multiple_columns_with_missing_last_in_both_directions() {
        let columns = Columns::parse("$.a as a, $.b as b").unwrap();
        let mut rows = [
            vec![Some(Value::from(1)), None],
            vec![Some(Value::from(2)), Some(Value::from(1))],
            vec![Some(Value::from(1)), Some(Value::from(3))],
        ];
        let sort = columns.sort_spec("a:asc,b:desc").unwrap();
        rows.sort_by(|a, b| compare_rows(a, b, &sort));
        assert_eq!(rows[0][1], Some(Value::from(3)));
        assert_eq!(rows[1][1], None);
        assert_eq!(rows[2][0], Some(Value::from(2)));
        assert!(Columns::parse("key, len($.a").unwrap_err().contains("byte"));
    }

    #[test]
    fn parse_evaluate_and_sort() {
        let c = Columns::parse(r#"key, coalesce($.a, 2) as amount, $["odd,key"] as x"#).unwrap();
        let r = RecordView {
            detected_format: None,
            key: Some("k"),
            value: Some(r#"{"a":3,"odd,key":"v"}"#),
            headers: &[],
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        let v = c.evaluate(&r, 0);
        assert_eq!(v[1], Some(Value::from(3)));
        assert_eq!(v[2], Some(Value::from("v")));
        let s = c.sort_spec("amount:desc").unwrap();
        assert_eq!(compare_rows(&v, &[None, None, None], &s), Ordering::Less);
        assert!(Columns::parse("key,,offset").unwrap_err().contains("byte"));
        assert!(Columns::parse("key as x, offset as x").is_err());
    }

    #[test]
    fn record_fields_aliases_and_error_positions() {
        let c =
            Columns::parse("key, partition, offset as off, timestamp, $.user.id as user").unwrap();
        let headers: Vec<_> = c.0.iter().map(|c| c.header.as_str()).collect();
        assert_eq!(headers, ["key", "partition", "off", "timestamp", "user"]);
        let r = RecordView {
            detected_format: None,
            key: Some("k"),
            value: Some(r#"{"user":{"id":9}}"#),
            headers: &[],
            partition: 2,
            offset: 5,
            timestamp_ms: 77,
            decode_error: None,
        };
        let v = c.evaluate(&r, 0);
        assert_eq!(v[0], Some(Value::from("k")));
        assert_eq!(v[1], Some(Value::from(2)));
        assert_eq!(v[2], Some(Value::from(5)));
        assert_eq!(v[3], Some(Value::from(77)));
        assert_eq!(v[4], Some(Value::from(9)));
        let err = Columns::parse("key, $.a as ").unwrap_err();
        assert!(err.contains("byte"), "{err}");
        assert!(Columns::parse("key, 'open").unwrap_err().contains("byte"));
        let c = Columns::parse("$.a as a").unwrap();
        assert!(c
            .sort_spec("nope")
            .unwrap_err()
            .contains("unknown sort column"));
    }
}
