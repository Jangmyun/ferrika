//! Record filter expressions, e.g. `$.amount > 100 && $.status == "PAID"`.
//!
//! A filter that starts with `$` is an expression rather than search text.
//!
//! - `$.a.b`, `$.items[0]`, `$["odd key"]`: a field of the JSON value (`$`
//!   alone is the whole value, as JSON when it parses, else as text)
//! - `key`, `partition`, `offset`, `timestamp` (ms), `headers.<name>`
//! - `decode_error` (`true` for a poison record: its value carries a Schema
//!   Registry schema id but its bytes do not decode with it, the schema
//!   cannot be used, or the registry has no schema with that id; key
//!   failures and lookups that may pass later, such as timeouts, do not
//!   count) and `decode_error_message` (why the value or key did not
//!   decode, transient lookup failures included; missing when nothing
//!   failed)
//! - `== != > >= < <=`, `=~` (regex, case-insensitive; a pattern that
//!   starts with `(?-i)` matches case), `contains` (text or array element,
//!   case-insensitive), `exists`, `&&`/`and`, `||`/`or`, `!`/`not`
//! - strings in `"…"` or `'…'`, numbers, `true`, `false`, `null`
//! - arithmetic `+ - * / %` and durations `500ms`, `30s`, `5m`, `2h`, `1d`
//!   (whole numbers, read as milliseconds): `timestamp > now() - 5m`
//! - functions (see [`FUNCTIONS`]): `lower(key) == "a"`, `len($.items) > 2`
//!
//! A bare operand is true when it exists and is not `null`, `false`, `0` or
//! `""`. Comparing a number with a numeric string compares numbers.
//!
//! `-` subtracts only right after an operand (`$.a - 1`, `now()-5m`), so
//! `$.a-b` stays the field `a-b` and `-5` after an operator is a number.
//! Integer arithmetic is exact and checked; `/` always gives a decimal
//! number. An overflow, a division by zero or an operand of the wrong type
//! makes the value missing, so it compares like a missing field (`>`, `<`
//! and `==` with a value are false).

use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;

use serde_json::Value;

/// The record fields an expression can read.
pub struct RecordView<'a> {
    /// Detected value format when decoding was requested.
    pub detected_format: Option<&'a str>,
    pub key: Option<&'a str>,
    pub value: Option<&'a str>,
    pub headers: &'a [(String, String)],
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    /// Why the key or value could not be decoded with its schema; `None`
    /// when nothing failed. Read as `decode_error` and
    /// `decode_error_message`.
    pub decode_error: Option<DecodeFailure<'a>>,
}

/// A record's key or value that did not decode (see [`RecordView`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeFailure<'a> {
    /// Why, e.g. `value: decode failed: …; key: lookup failed: …`
    /// (`decode_error_message`).
    pub message: &'a str,
    /// Whether it is a poison record (`decode_error`): the value's bytes do
    /// not decode, its schema cannot be used, or the registry has no
    /// schema with its id. Key failures and transient lookup failures
    /// leave it `false`.
    pub poison: bool,
}

/// The longest expression text accepted, in bytes.
const MAX_EXPR_LEN: usize = 16 * 1024;
/// How deeply `(`, `!`, unary `-` and function calls may nest. Parsing and
/// evaluation recurse once per level, so this bounds their stack use.
const MAX_DEPTH: usize = 64;
/// The most comparisons, arithmetic operations and function calls one
/// expression may hold.
const MAX_TERMS: usize = 1024;
/// The most memory, in bytes, the compiled patterns of one expression (`=~`
/// and `matches()` together) may take, measured as their compiled NFA.
const MAX_REGEX_BYTES: usize = 4 * 1024 * 1024;

/// What kind of value a record field or function gives (for completion and
/// help text; evaluation itself is dynamically typed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
    Text,
    Integer,
    Number,
    Boolean,
    /// Epoch milliseconds (an integer).
    Time,
    Any,
}

/// A record field an expression reads by name, e.g. `partition`.
pub struct RecordField {
    pub name: &'static str,
    pub kind: ValueKind,
    pub description: &'static str,
    read: fn(&RecordView) -> Option<Value>,
}

impl RecordField {
    /// The field's value in `record`; `None` when the record has none.
    pub fn read(&self, record: &RecordView) -> Option<Value> {
        (self.read)(record)
    }
}

impl fmt::Debug for RecordField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordField")
            .field("name", &self.name)
            .finish()
    }
}

/// The record fields readable by name (`headers.<name>` aside). Adding one
/// here makes it parse, evaluate, count as an expression start in
/// [`is_expression`] and show in completion.
pub const RECORD_FIELDS: &[RecordField] = &[
    RecordField {
        name: "detected_format",
        kind: ValueKind::Text,
        description: "detected value format",
        read: |r| r.detected_format.map(|v| Value::String(v.to_string())),
    },
    RecordField {
        name: "key",
        kind: ValueKind::Text,
        description: "the record key",
        read: |r| r.key.map(|k| Value::String(k.to_string())),
    },
    RecordField {
        name: "partition",
        kind: ValueKind::Integer,
        description: "the partition",
        read: |r| Some(Value::from(r.partition)),
    },
    RecordField {
        name: "offset",
        kind: ValueKind::Integer,
        description: "the offset",
        read: |r| Some(Value::from(r.offset)),
    },
    RecordField {
        name: "timestamp",
        kind: ValueKind::Time,
        description: "the record timestamp, epoch ms",
        read: |r| Some(Value::from(r.timestamp_ms)),
    },
    RecordField {
        name: "decode_error",
        kind: ValueKind::Boolean,
        description: "true for a poison record (the value has a schema id but does not decode)",
        read: |r| Some(Value::Bool(r.decode_error.is_some_and(|e| e.poison))),
    },
    RecordField {
        name: "decode_error_message",
        kind: ValueKind::Text,
        description: "why the key or value did not decode",
        read: |r| r.decode_error.map(|e| Value::String(e.message.to_string())),
    },
];

/// The record field called `word` (case-insensitive).
pub fn record_field(word: &str) -> Option<&'static RecordField> {
    RECORD_FIELDS
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(word))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Func {
    Lower,
    Upper,
    Trim,
    Len,
    StartsWith,
    EndsWith,
    Contains,
    Matches,
    Number,
    Int,
    String,
    Abs,
    Coalesce,
    Now,
    Ts,
}

/// A function an expression can call, e.g. `lower(key)`.
pub struct Function {
    pub name: &'static str,
    /// How to call it and what it gives, e.g. `lower(text) → text`.
    pub signature: &'static str,
    pub returns: ValueKind,
    min_args: usize,
    max_args: usize,
    func: Func,
}

impl Function {
    /// The fewest and most arguments it takes.
    pub fn arity(&self) -> (usize, usize) {
        (self.min_args, self.max_args)
    }
}

impl fmt::Debug for Function {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Function")
            .field("name", &self.name)
            .finish()
    }
}

const fn function(
    name: &'static str,
    signature: &'static str,
    returns: ValueKind,
    args: (usize, usize),
    func: Func,
) -> Function {
    Function {
        name,
        signature,
        returns,
        min_args: args.0,
        max_args: args.1,
        func,
    }
}

/// The functions expressions can call. A missing or unsuitable argument
/// makes the result missing (`coalesce` aside).
pub const FUNCTIONS: &[Function] = &[
    function(
        "lower",
        "lower(text) → text",
        ValueKind::Text,
        (1, 1),
        Func::Lower,
    ),
    function(
        "upper",
        "upper(text) → text",
        ValueKind::Text,
        (1, 1),
        Func::Upper,
    ),
    function(
        "trim",
        "trim(text) → text",
        ValueKind::Text,
        (1, 1),
        Func::Trim,
    ),
    function(
        "len",
        "len(text | array | object) → integer",
        ValueKind::Integer,
        (1, 1),
        Func::Len,
    ),
    function(
        "starts_with",
        "starts_with(text, prefix) → boolean (matches case)",
        ValueKind::Boolean,
        (2, 2),
        Func::StartsWith,
    ),
    function(
        "ends_with",
        "ends_with(text, suffix) → boolean (matches case)",
        ValueKind::Boolean,
        (2, 2),
        Func::EndsWith,
    ),
    function(
        "contains",
        "contains(text | array, part) → boolean (ignores case)",
        ValueKind::Boolean,
        (2, 2),
        Func::Contains,
    ),
    function(
        "matches",
        "matches(text, \"regex\") → boolean (ignores case)",
        ValueKind::Boolean,
        (2, 2),
        Func::Matches,
    ),
    function(
        "number",
        "number(value) → number",
        ValueKind::Number,
        (1, 1),
        Func::Number,
    ),
    function(
        "int",
        "int(value) → integer (drops the fraction)",
        ValueKind::Integer,
        (1, 1),
        Func::Int,
    ),
    function(
        "string",
        "string(value) → text",
        ValueKind::Text,
        (1, 1),
        Func::String,
    ),
    function(
        "abs",
        "abs(number) → number",
        ValueKind::Number,
        (1, 1),
        Func::Abs,
    ),
    function(
        "coalesce",
        "coalesce(a, b, …) → the first present, non-null value",
        ValueKind::Any,
        (1, 64),
        Func::Coalesce,
    ),
    function(
        "now",
        "now() → epoch ms",
        ValueKind::Time,
        (0, 0),
        Func::Now,
    ),
    function(
        "ts",
        "ts(\"2024-05-01T12:00:00Z\") → epoch ms",
        ValueKind::Time,
        (1, 1),
        Func::Ts,
    ),
];

/// The function called `word` (case-insensitive).
pub fn function_named(word: &str) -> Option<&'static Function> {
    FUNCTIONS.iter().find(|f| f.name.eq_ignore_ascii_case(word))
}

#[derive(Debug, Clone)]
pub struct Expr(Node);

/// A value computed from a record, such as `$.price * $.qty` or
/// `lower(key)`: an expression without comparisons. See
/// [`Expr::parse_value`].
#[derive(Debug, Clone)]
pub struct ValueExpr(Val);

#[derive(Debug, Clone)]
enum Node {
    // `a || b || c` is one flat list, so long chains recurse neither in
    // `eval` nor in `Drop`.
    Or(Vec<Node>),
    And(Vec<Node>),
    Not(Box<Node>),
    Compare(Val, Op, Val),
    /// `value =~ "pattern"`.
    Match(Val, regex::Regex),
    Exists(Val),
    Truthy(Val),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Op {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Contains,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Arith {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

#[derive(Debug, Clone)]
enum Val {
    Literal(Value),
    Path(Vec<Step>),
    Field(&'static RecordField),
    Header(String),
    Neg(Box<Val>),
    /// `a + b - c`: the first operand and the rest, applied left to right
    /// (flat, so long sums recurse neither in evaluation nor in `Drop`).
    Arith(Box<Val>, Vec<(Arith, Val)>),
    Call(Func, Vec<Val>),
    /// `matches(text, "pattern")`.
    MatchFn(Box<Val>, regex::Regex),
}

#[derive(Debug, Clone)]
enum Step {
    Field(String),
    Index(usize),
}

/// A token of the expression language. [`LexMode::Lenient`] adds
/// `PartialStr` and `Unknown` so text still being typed tokenizes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Token {
    Dollar,
    Dot,
    Comma,
    LBracket,
    RBracket,
    LParen,
    RParen,
    Ident(String),
    Str(String),
    Num(serde_json::Number),
    /// `5m`, `500ms`: whole milliseconds.
    Duration(i64),
    Op(&'static str),
    /// A string without its closing quote, up to the end of the text (lenient only).
    PartialStr {
        quote: char,
        text: String,
    },
    /// Text that is not a token, such as `#` or `1e999` (lenient only).
    Unknown(String),
}

/// A token and the byte range of the text it came from.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Spanned {
    pub token: Token,
    pub span: Range<usize>,
}

/// How [`lex`] treats text that is not a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LexMode {
    /// Stop at the first problem and report it (what [`Expr::parse`] uses).
    Strict,
    /// Keep going: an unclosed string becomes `PartialStr`, anything else `Unknown`.
    Lenient,
}

/// Two-character operators.
pub(crate) const OPERATORS: [&str; 7] = ["==", "!=", ">=", "<=", "=~", "&&", "||"];
/// One-character operators (a single `=` reads as `==`).
const SHORT_OPERATORS: [&str; 9] = ["<", ">", "!", "=", "+", "-", "*", "/", "%"];
/// Arithmetic operators.
pub(crate) const ARITHMETIC: [&str; 5] = ["+", "-", "*", "/", "%"];
/// Duration units and their milliseconds; `ms` before `m`.
pub(crate) const DURATION_UNITS: [(&str, i64); 5] = [
    ("ms", 1),
    ("s", 1_000),
    ("m", 60_000),
    ("h", 3_600_000),
    ("d", 86_400_000),
];

/// Whether `c` may appear in a field name after `.` (`$.a-b_2`).
pub fn is_name_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '-'
}

/// Whether `c` continues a bare word (`partition`, `lower`); unlike field
/// names after `.`, words stop at `-` so `timestamp-5m` subtracts.
fn is_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// Whether `query` is meant as an expression rather than search text: a
/// leading `?` (as `--where` accepts), `$` followed by `.`, `[`, a space or
/// nothing, a record field (`key`, `partition`, `offset`, `timestamp`,
/// `decode_error`, `decode_error_message`, `headers.<name>`) followed by an
/// operator, or a function name in lower case followed by `(`
/// (`lower(key) == "a"`). Names are matched as written, like record fields,
/// so `$100`, `$USD`, `key rotation` or `String(` stay text.
pub fn is_expression(query: &str) -> bool {
    let query = query.trim_start();
    if query.starts_with('?') {
        return true;
    }
    let mut chars = query.chars();
    if chars.next() == Some('$') {
        return chars
            .next()
            .is_none_or(|c| c == '.' || c == '[' || c.is_whitespace());
    }
    if let Some((name, _)) = query.split_once('(') {
        if FUNCTIONS.iter().any(|f| f.name == name) {
            return true;
        }
    }
    let field_len = query
        .find(|c: char| c.is_whitespace() || "=!<>".contains(c))
        .unwrap_or(query.len());
    let (field, rest) = query.split_at(field_len);
    let is_field = RECORD_FIELDS.iter().any(|f| f.name == field)
        || field
            .strip_prefix("headers.")
            .is_some_and(|name| !name.is_empty());
    let rest = rest.trim_start();
    is_field
        && (["==", "!=", ">", "<", "=~"]
            .iter()
            .any(|op| rest.starts_with(op))
            || ["contains", "exists"].iter().any(|word| {
                rest.strip_prefix(word)
                    .is_some_and(|after| after.chars().next().is_none_or(|c| !c.is_alphanumeric()))
            }))
}

/// The expression text without the optional leading `?`.
pub fn expression_text(query: &str) -> &str {
    query.trim_start().trim_start_matches('?')
}

/// The current time in epoch milliseconds, as `now()` reads it.
pub fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

impl Expr {
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut parser = Parser::new(text)?;
        let node = parser.or()?;
        parser.end()?;
        Ok(Expr(node))
    }

    /// Parses a value without comparisons, e.g. `$.price * $.qty`,
    /// `lower(key)` or `timestamp - ts("2024-05-01T00:00:00Z")`.
    pub fn parse_value(text: &str) -> Result<ValueExpr, String> {
        let mut parser = Parser::new(text)?;
        let value = parser.sum()?;
        parser.end()?;
        Ok(ValueExpr(value))
    }

    pub fn matches(&self, record: &RecordView) -> bool {
        // Parse the value once per record, only if a path needs it.
        let ctx = Ctx::new(record, None, None);
        eval(&self.0, &ctx)
    }

    /// [`Self::matches`] for a record whose value the caller already parsed
    /// (or changed) as JSON: `$` paths read `value` instead of parsing
    /// `record.value` again. With `value` `None` the record value is not
    /// JSON, so paths find nothing and `$` alone is its text.
    pub fn matches_parsed(&self, record: &RecordView, value: Option<&Value>) -> bool {
        let ctx = Ctx::new(record, Some(value), None);
        eval(&self.0, &ctx)
    }

    /// [`Self::matches`] with `now()` fixed at `now_ms` when given, so a
    /// bounded scan sees one time for every record; with `None` each record
    /// reads the clock (a live read's sliding window).
    pub fn matches_now(&self, record: &RecordView, now_ms: Option<i64>) -> bool {
        let ctx = Ctx::new(record, None, now_ms);
        eval(&self.0, &ctx)
    }

    /// [`Self::matches_parsed`] with `now()` fixed at `now_ms`, for tests
    /// and for scans that should see one time for every record.
    pub fn matches_at(&self, record: &RecordView, value: Option<&Value>, now_ms: i64) -> bool {
        let ctx = Ctx::new(record, Some(value), Some(now_ms));
        eval(&self.0, &ctx)
    }
}

/// A value expression could not be evaluated. Messages contain no record values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvalError(&'static str);

impl fmt::Display for EvalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for EvalError {}

impl ValueExpr {
    /// Evaluates a value expression, distinguishing missing fields from errors.
    /// `coalesce` skips errors as well as missing and null values, as in `eval`.
    pub fn try_eval(
        &self,
        record: &RecordView,
        value: Option<&Value>,
        now_ms: i64,
    ) -> Result<Option<Value>, EvalError> {
        Ctx::new(record, Some(value), Some(now_ms)).try_value(&self.0)
    }

    /// The value for `record`, whose value the caller parsed as JSON
    /// (`None`: not JSON, so paths find nothing and `$` is its text), with
    /// `now()` at `now_ms`. `None` when it is missing: a field the record
    /// lacks, an overflow, a division by zero or an unsuitable type.
    pub fn eval(&self, record: &RecordView, value: Option<&Value>, now_ms: i64) -> Option<Value> {
        self.try_eval(record, value, now_ms).ok().flatten()
    }

    /// [`Self::eval`] parsing `record.value` itself (only when a path needs
    /// it) and reading the clock (only when `now()` is used).
    pub fn eval_record(&self, record: &RecordView) -> Option<Value> {
        Ctx::new(record, None, None).value(&self.0)
    }
}

/// A total order for sorting values (e.g. a column of computed values):
/// `null`, booleans, numbers and numeric strings (by numeric value, exact
/// for large integers), other strings, arrays, objects. Values that compare
/// equal by kind and value are ordered by their text, so the order is
/// consistent for any sort.
pub fn compare_values(a: &Value, b: &Value) -> Ordering {
    let (ra, rb) = (sort_rank(a), sort_rank(b));
    ra.cmp(&rb).then_with(|| match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        _ if ra == 2 => match (sort_number(a), sort_number(b)) {
            (Some(x), Some(y)) => compare_numbers(x, y)
                .then_with(|| a.is_string().cmp(&b.is_string()))
                .then_with(|| text(a).cmp(&text(b))),
            _ => text(a).cmp(&text(b)),
        },
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => a.to_string().cmp(&b.to_string()),
    })
}

fn sort_rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) if sort_number(value).is_some() => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

/// A number, or a string that reads as a finite one.
fn sort_number(value: &Value) -> Option<Num> {
    match value {
        Value::Number(_) | Value::String(_) => num(value),
        _ => None,
    }
}

/// Orders two numbers by their exact values.
fn compare_numbers(a: Num, b: Num) -> Ordering {
    match (a, b) {
        (Num::Int(x), Num::Int(y)) => x.cmp(&y),
        (Num::Float(x), Num::Float(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
        (Num::Int(x), Num::Float(y)) => compare_int_float(x, y),
        (Num::Float(x), Num::Int(y)) => compare_int_float(y, x).reverse(),
    }
}

/// `i` against the finite `f`, exactly (no rounding of large integers).
fn compare_int_float(i: i128, f: f64) -> Ordering {
    // 2^127 is exact in f64; anything at or beyond it is out of i128 range.
    const LIMIT: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
    if f >= LIMIT {
        return Ordering::Less;
    }
    if f < -LIMIT {
        return Ordering::Greater;
    }
    let whole = f.trunc() as i128;
    match i.cmp(&whole) {
        Ordering::Equal => 0.0f64.partial_cmp(&f.fract()).unwrap_or(Ordering::Equal),
        other => other,
    }
}

fn describe(token: &Token) -> String {
    match token {
        Token::Ident(s) => format!("'{s}'"),
        Token::Str(s) => format!("\"{s}\""),
        Token::Num(n) => n.to_string(),
        Token::Duration(ms) => format!("{ms}ms"),
        Token::Op(o) => format!("'{o}'"),
        Token::Dollar => "'$'".into(),
        Token::Dot => "'.'".into(),
        Token::Comma => "','".into(),
        Token::LBracket => "'['".into(),
        Token::RBracket => "']'".into(),
        Token::LParen => "'('".into(),
        Token::RParen => "')'".into(),
        Token::PartialStr { quote, text } => format!("{quote}{text}"),
        Token::Unknown(s) => format!("'{s}'"),
    }
}

fn tokenize(text: &str) -> Result<Vec<Token>, String> {
    match lex(text, LexMode::Strict) {
        (_, Some(e)) => Err(e),
        (tokens, None) => Ok(tokens.into_iter().map(|t| t.token).collect()),
    }
}

/// Whether `token` ends an operand, so a `-` after it subtracts.
fn ends_operand(token: Option<&Token>) -> bool {
    match token {
        Some(
            Token::Num(_)
            | Token::Str(_)
            | Token::Duration(_)
            | Token::RParen
            | Token::RBracket
            | Token::Dollar,
        ) => true,
        Some(Token::Ident(w)) => !["and", "or", "not", "contains", "exists"]
            .iter()
            .any(|k| w.eq_ignore_ascii_case(k)),
        _ => false,
    }
}

/// Splits `text` into tokens with their byte ranges. In strict mode the
/// first problem stops lexing and is returned with the tokens before it; in
/// lenient mode there is never an error.
pub(crate) fn lex(text: &str, mode: LexMode) -> (Vec<Spanned>, Option<String>) {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    // Byte offset of the `i`th character (the text's length past the end).
    let at = |i: usize| chars.get(i).map_or(text.len(), |&(b, _)| b);
    let ch = |i: usize| chars.get(i).map(|&(_, c)| c);
    let lenient = mode == LexMode::Lenient;
    let mut tokens: Vec<Spanned> = Vec::new();
    let mut i = 0;
    while let Some(c) = ch(i) {
        let start = i;
        let next = ch(i + 1);
        let last = tokens.last().map(|t| &t.token);
        let token = match c {
            c if c.is_whitespace() => {
                i += 1;
                continue;
            }
            '$' => {
                i += 1;
                Token::Dollar
            }
            // In a path (`$.a.0`) a dot is a separator even before a digit.
            '.' if !next.is_some_and(|n| n.is_ascii_digit())
                || matches!(
                    last,
                    Some(Token::Dollar | Token::Ident(_) | Token::RBracket)
                ) =>
            {
                i += 1;
                Token::Dot
            }
            // A field name after a dot may start with a digit (`$.2fa`).
            c if last == Some(&Token::Dot) && is_name_char(c) => {
                while ch(i).is_some_and(is_name_char) {
                    i += 1;
                }
                Token::Ident(text[at(start)..at(i)].to_string())
            }
            ',' => {
                i += 1;
                Token::Comma
            }
            '[' => {
                i += 1;
                Token::LBracket
            }
            ']' => {
                i += 1;
                Token::RBracket
            }
            '(' => {
                i += 1;
                Token::LParen
            }
            ')' => {
                i += 1;
                Token::RParen
            }
            '"' | '\'' => {
                let quote = c;
                let mut s = String::new();
                i += 1;
                let mut closed = false;
                while let Some(c) = ch(i) {
                    match c {
                        // Only quotes and backslashes are escaped, so regex
                        // classes such as \d keep their backslash.
                        '\\' => {
                            match ch(i + 1) {
                                Some(e) if e == quote || e == '\\' => s.push(e),
                                Some(e) => {
                                    s.push('\\');
                                    s.push(e);
                                }
                                None => s.push('\\'),
                            }
                            i += 2;
                        }
                        q if q == quote => {
                            i += 1;
                            closed = true;
                            break;
                        }
                        c => {
                            s.push(c);
                            i += 1;
                        }
                    }
                }
                i = i.min(chars.len());
                match (closed, lenient) {
                    (true, _) => Token::Str(s),
                    (false, true) => Token::PartialStr { quote, text: s },
                    (false, false) => {
                        return (tokens, Some("Unclosed string in the expression".into()))
                    }
                }
            }
            // A `-` right after an operand subtracts (the operator arm).
            c if c.is_ascii_digit()
                || (c == '.' && next.is_some_and(|n| n.is_ascii_digit()))
                || (c == '-'
                    && next.is_some_and(|n| n.is_ascii_digit())
                    && !ends_operand(last)) =>
            {
                i += 1;
                while let Some(c) = ch(i) {
                    let exponent_sign =
                        matches!(c, '+' | '-') && matches!(ch(i - 1), Some('e' | 'E'));
                    if !(c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E') || exponent_sign) {
                        break;
                    }
                    i += 1;
                }
                let s = &text[at(start)..at(i)];
                // A whole number directly followed by a unit is a duration;
                // the unit ends where a word ends, so `5m-30s` subtracts.
                let unit = DURATION_UNITS.iter().find(|(u, _)| {
                    let end = i + u.chars().count();
                    text[at(i)..].starts_with(u) && !ch(end).is_some_and(is_word_char)
                });
                if let Some((u, unit_ms)) = unit {
                    i += u.chars().count();
                    let ms = s.parse::<i64>().ok().and_then(|n| n.checked_mul(*unit_ms));
                    let written = &text[at(start)..at(i)];
                    match (ms, lenient) {
                        (Some(ms), _) => Token::Duration(ms),
                        (None, true) => Token::Unknown(written.to_string()),
                        (None, false) => {
                            return (
                                tokens,
                                Some(format!(
                                    "'{written}' is not a duration (use a whole number: 500ms, 30s, 5m, 2h, 1d)"
                                )),
                            )
                        }
                    }
                } else {
                    // Integers stay exact so large ids compare without f64 rounding.
                    let n = if let Ok(n) = s.parse::<i64>() {
                        Some(serde_json::Number::from(n))
                    } else if let Ok(n) = s.parse::<u64>() {
                        Some(serde_json::Number::from(n))
                    } else {
                        s.parse::<f64>().ok().and_then(serde_json::Number::from_f64)
                    };
                    match (n, lenient) {
                        (Some(n), _) => Token::Num(n),
                        (None, true) => Token::Unknown(s.to_string()),
                        (None, false) => return (tokens, Some(format!("'{s}' is not a number"))),
                    }
                }
            }
            c if c.is_alphabetic() || c == '_' => {
                while ch(i).is_some_and(is_word_char) {
                    i += 1;
                }
                Token::Ident(text[at(start)..at(i)].to_string())
            }
            _ => {
                let two = &text[at(i)..at((i + 2).min(chars.len()))];
                let op = OPERATORS
                    .into_iter()
                    .find(|o| *o == two)
                    .or_else(|| SHORT_OPERATORS.into_iter().find(|o| o.starts_with(c)));
                match op {
                    // A single '=' reads as '=='.
                    Some("=") => {
                        i += 1;
                        Token::Op("==")
                    }
                    Some(o) => {
                        i += o.len();
                        Token::Op(o)
                    }
                    None if lenient => {
                        i += 1;
                        Token::Unknown(c.to_string())
                    }
                    None => return (tokens, Some(format!("Unexpected '{c}' in the expression"))),
                }
            }
        };
        tokens.push(Spanned {
            token,
            span: at(start)..at(i),
        });
    }
    (tokens, None)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    /// Current `(`/`!`/`-`/call nesting.
    depth: usize,
    /// Comparisons, arithmetic operations and calls parsed so far.
    terms: usize,
    /// Compiled size of the patterns parsed so far (see [`MAX_REGEX_BYTES`]).
    regex_bytes: usize,
}

/// The error for patterns beyond [`MAX_REGEX_BYTES`].
fn too_big() -> String {
    format!(
        "The patterns in the expression are too large (max {} MiB compiled in total); use simpler or fewer patterns",
        MAX_REGEX_BYTES / (1024 * 1024)
    )
}

/// The size `pattern` compiles to (its NFA, case-insensitive as
/// [`Parser::compile_pattern`] builds it), refused when larger than `limit`.
fn pattern_size(pattern: &str, limit: usize) -> Result<usize, String> {
    use regex_automata::nfa::thompson;
    let nfa = thompson::Compiler::new()
        .syntax(regex_automata::util::syntax::Config::new().case_insensitive(true))
        .configure(thompson::Config::new().nfa_size_limit(Some(limit)))
        .build(pattern)
        .map_err(|e| match e.size_limit() {
            Some(_) => too_big(),
            None => format!("Invalid pattern: {e}"),
        })?;
    let size = nfa.memory_usage();
    if size > limit {
        return Err(too_big());
    }
    Ok(size)
}

fn arith_op(token: Option<&Token>, ops: &[(&str, Arith)]) -> Option<Arith> {
    match token {
        Some(Token::Op(o)) => ops.iter().find(|(s, _)| s == o).map(|(_, a)| *a),
        _ => None,
    }
}

const SUM_OPS: [(&str, Arith); 2] = [("+", Arith::Add), ("-", Arith::Sub)];
const PRODUCT_OPS: [(&str, Arith); 3] = [("*", Arith::Mul), ("/", Arith::Div), ("%", Arith::Rem)];

impl Parser {
    fn new(text: &str) -> Result<Self, String> {
        if text.len() > MAX_EXPR_LEN {
            return Err(format!(
                "The expression is too long (max {MAX_EXPR_LEN} bytes)"
            ));
        }
        Ok(Parser {
            tokens: tokenize(text)?,
            pos: 0,
            depth: 0,
            terms: 0,
            regex_bytes: 0,
        })
    }

    fn end(&self) -> Result<(), String> {
        match self.peek() {
            None => Ok(()),
            Some(t) => Err(format!("Unexpected {} in the expression", describe(t))),
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let t = self.tokens.get(self.pos).cloned();
        self.pos += 1;
        t
    }

    fn word(&self, w: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident(s)) if s.eq_ignore_ascii_case(w))
    }

    /// Enters one nesting level, refusing nesting beyond [`MAX_DEPTH`].
    fn descend(&mut self) -> Result<(), String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(format!(
                "The expression nests too deeply (max {MAX_DEPTH} levels of '(', '!', '-' or function calls)"
            ));
        }
        Ok(())
    }

    /// Compiles a `=~` or `matches()` pattern (case-insensitive unless it
    /// starts with `(?-i)`), within the expression's [`MAX_REGEX_BYTES`].
    fn compile_pattern(&mut self, pattern: &str) -> Result<regex::Regex, String> {
        let re = regex::RegexBuilder::new(pattern)
            .case_insensitive(true)
            .build()
            .map_err(|e| {
                if matches!(e, regex::Error::CompiledTooBig(_)) {
                    return too_big();
                }
                let text = e.to_string();
                format!(
                    "Invalid pattern: {}",
                    text.lines().last().unwrap_or(&text).trim()
                )
            })?;
        let remaining = MAX_REGEX_BYTES.saturating_sub(self.regex_bytes);
        self.regex_bytes += pattern_size(pattern, remaining)?;
        Ok(re)
    }

    /// Counts one more term, refusing more than [`MAX_TERMS`].
    fn add_term(&mut self) -> Result<(), String> {
        self.terms += 1;
        if self.terms > MAX_TERMS {
            return Err(format!(
                "The expression has too many terms (max {MAX_TERMS})"
            ));
        }
        Ok(())
    }

    fn or(&mut self) -> Result<Node, String> {
        let mut items = vec![self.and()?];
        while self.peek() == Some(&Token::Op("||")) || self.word("or") {
            self.pos += 1;
            items.push(self.and()?);
        }
        Ok(match items.len() {
            1 => items.remove(0),
            _ => Node::Or(items),
        })
    }

    fn and(&mut self) -> Result<Node, String> {
        let mut items = vec![self.not()?];
        while self.peek() == Some(&Token::Op("&&")) || self.word("and") {
            self.pos += 1;
            items.push(self.not()?);
        }
        Ok(match items.len() {
            1 => items.remove(0),
            _ => Node::And(items),
        })
    }

    fn not(&mut self) -> Result<Node, String> {
        if self.peek() == Some(&Token::Op("!")) || self.word("not") {
            self.pos += 1;
            self.descend()?;
            let inner = self.not()?;
            self.depth -= 1;
            return Ok(Node::Not(Box::new(inner)));
        }
        self.comparison()
    }

    /// Whether the next token continues a value or compares it.
    fn continues_value(&self) -> bool {
        matches!(
            self.peek(),
            Some(Token::Op(
                "+" | "-" | "*" | "/" | "%" | "==" | "!=" | ">" | ">=" | "<" | "<=" | "=~"
            ))
        ) || self.word("exists")
            || self.word("contains")
    }

    fn comparison(&mut self) -> Result<Node, String> {
        let left = if self.peek() == Some(&Token::LParen) {
            self.pos += 1;
            self.descend()?;
            let inner = self.or()?;
            self.depth -= 1;
            if self.next() != Some(Token::RParen) {
                return Err("Missing ')' in the expression".into());
            }
            if !self.continues_value() {
                return Ok(inner);
            }
            // `($.a + 1) * 2 > 5`: the group was a value.
            let Node::Truthy(value) = inner else {
                return Err(
                    "A condition in '( )' cannot be compared or computed with; use && or ||".into(),
                );
            };
            self.sum_from(value)?
        } else {
            self.add_term()?;
            self.sum()?
        };
        if self.word("exists") {
            self.pos += 1;
            return Ok(Node::Exists(left));
        }
        let op = match self.peek() {
            Some(Token::Op("==")) => Op::Eq,
            Some(Token::Op("!=")) => Op::Ne,
            Some(Token::Op(">")) => Op::Gt,
            Some(Token::Op(">=")) => Op::Ge,
            Some(Token::Op("<")) => Op::Lt,
            Some(Token::Op("<=")) => Op::Le,
            Some(Token::Op("=~")) => {
                self.pos += 1;
                return match self.sum()? {
                    Val::Literal(Value::String(p)) => {
                        Ok(Node::Match(left, self.compile_pattern(&p)?))
                    }
                    _ => Err("'=~' needs a quoted pattern".into()),
                };
            }
            _ if self.word("contains") => Op::Contains,
            _ => return Ok(Node::Truthy(left)),
        };
        self.pos += 1;
        let right = self.sum()?;
        Ok(Node::Compare(left, op, right))
    }

    /// `a + b - c`.
    fn sum(&mut self) -> Result<Val, String> {
        let first = self.unary()?;
        self.sum_from(first)
    }

    /// The rest of a sum whose first operand is `first`.
    fn sum_from(&mut self, first: Val) -> Result<Val, String> {
        let first = self.product_from(first)?;
        let mut rest = Vec::new();
        while let Some(op) = arith_op(self.peek(), &SUM_OPS) {
            self.pos += 1;
            self.add_term()?;
            let operand = self.unary()?;
            rest.push((op, self.product_from(operand)?));
        }
        Ok(flat(first, rest))
    }

    /// The rest of a product (`* / %`) whose first operand is `first`.
    fn product_from(&mut self, first: Val) -> Result<Val, String> {
        let mut rest = Vec::new();
        while let Some(op) = arith_op(self.peek(), &PRODUCT_OPS) {
            self.pos += 1;
            self.add_term()?;
            rest.push((op, self.unary()?));
        }
        Ok(flat(first, rest))
    }

    fn unary(&mut self) -> Result<Val, String> {
        if self.peek() == Some(&Token::Op("-")) {
            self.pos += 1;
            self.descend()?;
            self.add_term()?;
            let inner = self.unary()?;
            self.depth -= 1;
            return Ok(Val::Neg(Box::new(inner)));
        }
        self.operand()
    }

    fn operand(&mut self) -> Result<Val, String> {
        match self.next() {
            Some(Token::LParen) => {
                self.descend()?;
                let inner = self.sum()?;
                self.depth -= 1;
                if self.next() != Some(Token::RParen) {
                    return Err("Missing ')' in the expression".into());
                }
                Ok(inner)
            }
            Some(Token::Dollar) => {
                let mut steps = Vec::new();
                loop {
                    match self.peek() {
                        Some(Token::Dot) => {
                            self.pos += 1;
                            match self.next() {
                                Some(Token::Ident(f)) => steps.push(Step::Field(f)),
                                Some(Token::Str(f)) => steps.push(Step::Field(f)),
                                Some(Token::Num(n)) => steps.push(Step::Field(n.to_string())),
                                _ => return Err("Expected a field name after '.'".into()),
                            }
                        }
                        Some(Token::LBracket) => {
                            self.pos += 1;
                            match self.next() {
                                Some(Token::Num(n)) if index_of(&n).is_some() => {
                                    steps.push(Step::Index(index_of(&n).unwrap_or_default()))
                                }
                                Some(Token::Str(f)) => steps.push(Step::Field(f)),
                                _ => return Err("Expected an index or quoted name in '[]'".into()),
                            }
                            if self.next() != Some(Token::RBracket) {
                                return Err("Missing ']' in the expression".into());
                            }
                        }
                        _ => break,
                    }
                }
                Ok(Val::Path(steps))
            }
            Some(Token::Str(s)) => Ok(Val::Literal(Value::String(s))),
            Some(Token::Num(n)) => Ok(Val::Literal(Value::Number(n))),
            Some(Token::Duration(ms)) => Ok(Val::Literal(Value::from(ms))),
            Some(Token::Ident(word)) if self.peek() == Some(&Token::LParen) => self.call(&word),
            Some(Token::Ident(word)) => {
                if let Some(field) = record_field(&word) {
                    return Ok(Val::Field(field));
                }
                match word.to_ascii_lowercase().as_str() {
                    "true" => Ok(Val::Literal(Value::Bool(true))),
                    "false" => Ok(Val::Literal(Value::Bool(false))),
                    "null" => Ok(Val::Literal(Value::Null)),
                    "headers" => {
                        if self.next() != Some(Token::Dot) {
                            return Err("Use headers.<name>".into());
                        }
                        match self.next() {
                            Some(Token::Ident(h)) | Some(Token::Str(h)) => Ok(Val::Header(h)),
                            _ => Err("Expected a header name after 'headers.'".into()),
                        }
                    }
                    _ => {
                        let names: Vec<&str> = RECORD_FIELDS.iter().map(|f| f.name).collect();
                        let hint = if function_named(&word).is_some() {
                            format!(" ('{word}' is a function: {word}(…))")
                        } else {
                            String::new()
                        };
                        Err(format!(
                            "Unknown name '{word}' (use $.field, {}, headers.<name> or a function such as lower(…)){hint}",
                            names.join(", ")
                        ))
                    }
                }
            }
            Some(t) => Err(format!("Unexpected {} in the expression", describe(&t))),
            None => Err("The expression ends too early".into()),
        }
    }

    /// `name(arg, …)`, with the `(` next.
    fn call(&mut self, name: &str) -> Result<Val, String> {
        let Some(f) = function_named(name) else {
            let names: Vec<&str> = FUNCTIONS.iter().map(|f| f.name).collect();
            return Err(format!(
                "Unknown function '{name}' (functions: {})",
                names.join(", ")
            ));
        };
        self.pos += 1; // `(`
        self.descend()?;
        self.add_term()?;
        let mut args = Vec::new();
        if self.peek() == Some(&Token::RParen) {
            self.pos += 1;
        } else {
            loop {
                args.push(self.sum()?);
                match self.next() {
                    Some(Token::Comma) => {}
                    Some(Token::RParen) => break,
                    _ => return Err(format!("Expected ',' or ')' in {}(…)", f.name)),
                }
            }
        }
        self.depth -= 1;
        if args.len() < f.min_args || args.len() > f.max_args {
            return Err(format!(
                "{}() takes {} ({})",
                f.name,
                match (f.min_args, f.max_args) {
                    (0, 0) => "no arguments".to_string(),
                    (1, 1) => "1 argument".to_string(),
                    (a, b) if a == b => format!("{a} arguments"),
                    (a, _) => format!("at least {a} argument{}", if a == 1 { "" } else { "s" }),
                },
                f.signature
            ));
        }
        match f.func {
            Func::Matches => {
                let pattern = args.pop();
                let text = args.pop();
                match (text, pattern) {
                    (Some(text), Some(Val::Literal(Value::String(p)))) => {
                        Ok(Val::MatchFn(Box::new(text), self.compile_pattern(&p)?))
                    }
                    _ => Err("matches() needs a quoted pattern as its second argument".into()),
                }
            }
            // A quoted time is read once, here, and must be valid.
            Func::Ts => match args.first() {
                Some(Val::Literal(Value::String(s))) => match parse_rfc3339(s) {
                    Some(ms) => Ok(Val::Literal(Value::from(ms))),
                    None => Err(format!(
                        "ts(): '{s}' is not an RFC 3339 time (e.g. 2024-05-01T12:00:00Z)"
                    )),
                },
                _ => Ok(Val::Call(f.func, args)),
            },
            func => Ok(Val::Call(func, args)),
        }
    }
}

/// `first` alone, or `first` and the operations after it.
fn flat(first: Val, rest: Vec<(Arith, Val)>) -> Val {
    if rest.is_empty() {
        first
    } else {
        Val::Arith(Box::new(first), rest)
    }
}

fn parse_rfc3339(text: &str) -> Option<i64> {
    text.trim()
        .parse::<jiff::Timestamp>()
        .ok()
        .map(|t| t.as_millisecond())
}

/// A whole, non-negative number as an array index (`[2]` or `[2.0]`).
fn index_of(n: &serde_json::Number) -> Option<usize> {
    n.as_u64()
        .or_else(|| {
            n.as_f64()
                .filter(|f| *f >= 0.0 && f.fract() == 0.0 && *f < u64::MAX as f64)
                .map(|f| f as u64)
        })
        .and_then(|i| usize::try_from(i).ok())
}

struct Ctx<'a, 'r> {
    record: &'a RecordView<'r>,
    json: std::cell::OnceCell<Option<std::borrow::Cow<'a, Value>>>,
    /// `now()`, read at most once per evaluation.
    now: std::cell::OnceCell<i64>,
}

impl<'a, 'r> Ctx<'a, 'r> {
    /// `parsed`: `Some` when the caller parsed the value already (`Some(None)`:
    /// not JSON); `now`: a fixed `now()`.
    fn new(
        record: &'a RecordView<'r>,
        parsed: Option<Option<&'a Value>>,
        now: Option<i64>,
    ) -> Self {
        let json = std::cell::OnceCell::new();
        if let Some(value) = parsed {
            let _ = json.set(value.map(std::borrow::Cow::Borrowed));
        }
        let now_cell = std::cell::OnceCell::new();
        if let Some(now) = now {
            let _ = now_cell.set(now);
        }
        Ctx {
            record,
            json,
            now: now_cell,
        }
    }

    fn value_json(&self) -> Option<&Value> {
        self.json
            .get_or_init(|| {
                self.record
                    .value
                    .and_then(|v| serde_json::from_str(v).ok())
                    .map(std::borrow::Cow::Owned)
            })
            .as_deref()
    }

    fn now(&self) -> i64 {
        *self.now.get_or_init(now_ms)
    }

    fn try_value(&self, val: &Val) -> Result<Option<Value>, EvalError> {
        let invalid = || EvalError("invalid function argument");
        match val {
            Val::Neg(inner) => {
                let Some(v) = self.try_value(inner)? else {
                    return Ok(None);
                };
                let n = arith_num(&v).ok_or(EvalError("expected a number"))?;
                let result = match n {
                    Num::Int(i) => i.checked_neg().and_then(int_value),
                    Num::Float(f) => float_value(-f),
                };
                result.map(Some).ok_or(EvalError("numeric overflow"))
            }
            Val::Arith(first, rest) => {
                let Some(mut acc) = self.try_value(first)? else {
                    return Ok(None);
                };
                for (op, operand) in rest {
                    let Some(rhs) = self.try_value(operand)? else {
                        return Ok(None);
                    };
                    arith_num(&acc).ok_or(EvalError("expected a number"))?;
                    let b = arith_num(&rhs).ok_or(EvalError("expected a number"))?;
                    if matches!(op, Arith::Div | Arith::Rem) && to_f64(b) == 0.0 {
                        return Err(EvalError("division by zero"));
                    }
                    acc = arith(*op, &acc, &rhs).ok_or(EvalError("numeric overflow"))?;
                }
                Ok(Some(acc))
            }
            Val::MatchFn(inner, re) => Ok(self
                .try_value(inner)?
                .map(|v| Value::Bool(re.is_match(&text(&v))))),
            Val::Call(Func::Coalesce, args) => {
                for arg in args {
                    if let Ok(Some(v)) = self.try_value(arg) {
                        if !v.is_null() {
                            return Ok(Some(v));
                        }
                    }
                }
                Ok(None)
            }
            Val::Call(func, args) => {
                let mut literals = Vec::with_capacity(args.len());
                for arg in args {
                    let Some(v) = self.try_value(arg)? else {
                        return Ok(None);
                    };
                    literals.push(Val::Literal(v));
                }
                self.call(*func, &literals).map(Some).ok_or_else(invalid)
            }
            _ => Ok(self.value(val)),
        }
    }

    /// The value; `None` when it does not exist or cannot be computed.
    fn value(&self, val: &Val) -> Option<Value> {
        let r = self.record;
        match val {
            Val::Literal(v) => Some(v.clone()),
            Val::Field(field) => field.read(r),
            Val::Header(name) => r
                .headers
                .iter()
                .rev()
                .find(|(k, _)| k == name)
                .map(|(_, v)| Value::String(v.clone())),
            Val::Path(steps) => {
                let Some(root) = self.value_json() else {
                    // Not JSON: only `$` itself means something (the text).
                    return steps
                        .is_empty()
                        .then(|| r.value.map(|v| Value::String(v.to_string())))
                        .flatten();
                };
                let mut current = root;
                for step in steps {
                    current = match step {
                        Step::Field(f) => current.get(f)?,
                        Step::Index(i) => current.get(*i)?,
                    };
                }
                Some(current.clone())
            }
            Val::Neg(inner) => match arith_num(&self.value(inner)?)? {
                Num::Int(i) => int_value(i.checked_neg()?),
                Num::Float(f) => float_value(-f),
            },
            Val::Arith(first, rest) => {
                let mut acc = self.value(first)?;
                for (op, operand) in rest {
                    acc = arith(*op, &acc, &self.value(operand)?)?;
                }
                Some(acc)
            }
            Val::MatchFn(inner, re) => {
                let v = self.value(inner)?;
                Some(Value::Bool(re.is_match(&text(&v))))
            }
            Val::Call(func, args) => self.call(*func, args),
        }
    }

    fn call(&self, func: Func, args: &[Val]) -> Option<Value> {
        match func {
            Func::Coalesce => {
                return args
                    .iter()
                    .find_map(|a| self.value(a).filter(|v| !v.is_null()))
            }
            Func::Now => return Some(Value::from(self.now())),
            _ => {}
        }
        let mut values = Vec::with_capacity(args.len());
        for a in args {
            values.push(self.value(a)?);
        }
        let first = values.first()?;
        let second = values.get(1);
        match func {
            Func::Lower => Some(Value::String(scalar_text(first)?.to_lowercase())),
            Func::Upper => Some(Value::String(scalar_text(first)?.to_uppercase())),
            Func::Trim => Some(Value::String(scalar_text(first)?.trim().to_string())),
            Func::Len => {
                let n = match first {
                    Value::String(s) => s.chars().count(),
                    Value::Array(a) => a.len(),
                    Value::Object(o) => o.len(),
                    _ => return None,
                };
                Some(Value::from(n as u64))
            }
            Func::StartsWith => Some(Value::Bool(
                scalar_text(first)?.starts_with(&scalar_text(second?)?),
            )),
            Func::EndsWith => Some(Value::Bool(
                scalar_text(first)?.ends_with(&scalar_text(second?)?),
            )),
            Func::Contains => Some(Value::Bool(contains(first, second?))),
            Func::Number => match first {
                Value::Number(_) | Value::String(_) => num_value(arith_num(first)?),
                _ => None,
            },
            Func::Int => match first {
                Value::Number(_) | Value::String(_) => match num(first)? {
                    Num::Int(i) => int_value(i),
                    Num::Float(f) => {
                        let t = f.trunc();
                        (t > -9.3e18 && t < 9.3e18).then(|| int_value(t as i128))?
                    }
                },
                _ => None,
            },
            Func::String => Some(Value::String(text(first))),
            Func::Abs => match arith_num(first)? {
                Num::Int(i) => int_value(i.checked_abs()?),
                Num::Float(f) => float_value(f.abs()),
            },
            Func::Ts => match first {
                Value::String(s) => parse_rfc3339(s).map(Value::from),
                Value::Number(_) => match num(first)? {
                    Num::Int(i) => int_value(i),
                    Num::Float(_) => None,
                },
                _ => None,
            },
            // Handled before the arguments are read.
            Func::Coalesce | Func::Now | Func::Matches => None,
        }
    }
}

/// A number as arithmetic sees it: exact integers, or finite floats.
#[derive(Debug, Clone, Copy)]
enum Num {
    Int(i128),
    Float(f64),
}

/// A number or numeric string as a [`Num`].
fn num(value: &Value) -> Option<Num> {
    if let Some(i) = as_integer(value) {
        return Some(Num::Int(i));
    }
    as_number(value).filter(|f| f.is_finite()).map(Num::Float)
}

/// [`num`] for arithmetic and conversions: an integer string beyond the
/// i64/u64 range (only strings can hold one; such JSON numbers are already
/// floats) is used as a float, as the same number in JSON would be.
fn arith_num(value: &Value) -> Option<Num> {
    match num(value)? {
        Num::Int(i) if i64::try_from(i).is_err() && u64::try_from(i).is_err() => {
            Some(Num::Float(i as f64))
        }
        n => Some(n),
    }
}

fn int_value(i: i128) -> Option<Value> {
    if let Ok(i) = i64::try_from(i) {
        return Some(Value::from(i));
    }
    u64::try_from(i).ok().map(Value::from)
}

fn float_value(f: f64) -> Option<Value> {
    serde_json::Number::from_f64(f).map(Value::Number)
}

fn num_value(n: Num) -> Option<Value> {
    match n {
        Num::Int(i) => int_value(i),
        Num::Float(f) => float_value(f),
    }
}

fn to_f64(n: Num) -> f64 {
    match n {
        Num::Int(i) => i as f64,
        Num::Float(f) => f,
    }
}

/// `a op b`; `None` on a non-number, an overflow or a division by zero.
fn arith(op: Arith, a: &Value, b: &Value) -> Option<Value> {
    let (x, y) = (arith_num(a)?, arith_num(b)?);
    if op == Arith::Div {
        let d = to_f64(y);
        return if d == 0.0 {
            None
        } else {
            float_value(to_f64(x) / d)
        };
    }
    if let (Num::Int(x), Num::Int(y)) = (x, y) {
        let r = match op {
            Arith::Add => x.checked_add(y),
            Arith::Sub => x.checked_sub(y),
            Arith::Mul => x.checked_mul(y),
            Arith::Rem => x.checked_rem(y),
            Arith::Div => None,
        }?;
        return int_value(r);
    }
    let (x, y) = (to_f64(x), to_f64(y));
    let r = match op {
        Arith::Add => x + y,
        Arith::Sub => x - y,
        Arith::Mul => x * y,
        Arith::Rem if y == 0.0 => return None,
        Arith::Rem => x % y,
        Arith::Div => return None,
    };
    float_value(r)
}

/// Text, numbers and booleans as text; `None` for null, arrays and objects.
fn scalar_text(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(_) | Value::Bool(_) => Some(value.to_string()),
        _ => None,
    }
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

fn as_number(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// The value as an exact integer when it is one (a JSON integer or an
/// integer string), so large ids compare without f64 rounding.
fn as_integer(value: &Value) -> Option<i128> {
    match value {
        Value::Number(n) => n
            .as_i64()
            .map(i128::from)
            .or_else(|| n.as_u64().map(i128::from)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Orders two values: numerically when either is a number and both read as
/// numbers, else as text.
fn order(a: &Value, b: &Value) -> Option<Ordering> {
    if a.is_number() || b.is_number() {
        if let (Some(x), Some(y)) = (as_integer(a), as_integer(b)) {
            return Some(x.cmp(&y));
        }
        if let (Some(x), Some(y)) = (as_number(a), as_number(b)) {
            return x.partial_cmp(&y);
        }
    }
    match (a, b) {
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

fn equal(a: &Value, b: &Value) -> bool {
    match order(a, b) {
        Some(o) => o == Ordering::Equal,
        None => a == b,
    }
}

/// `l contains r`: an array element (text ignoring case), or text ignoring case.
fn contains(l: &Value, r: &Value) -> bool {
    match l {
        Value::Array(items) => items.iter().any(|i| match (i, r) {
            (Value::String(x), Value::String(y)) => x.to_lowercase() == y.to_lowercase(),
            _ => equal(i, r),
        }),
        _ => text(l).to_lowercase().contains(&text(r).to_lowercase()),
    }
}

fn eval(node: &Node, ctx: &Ctx) -> bool {
    match node {
        Node::Or(items) => items.iter().any(|n| eval(n, ctx)),
        Node::And(items) => items.iter().all(|n| eval(n, ctx)),
        Node::Not(a) => !eval(a, ctx),
        Node::Exists(a) => ctx.value(a).is_some(),
        Node::Truthy(a) => ctx.value(a).is_some_and(|v| truthy(&v)),
        Node::Match(left, re) => ctx.value(left).is_some_and(|v| re.is_match(&text(&v))),
        Node::Compare(left, op, right) => {
            let l = ctx.value(left);
            let r = ctx.value(right);
            match (l, r, op) {
                (None, None, Op::Eq) => true,
                (None, Some(r), Op::Eq) => r.is_null(),
                (Some(l), None, Op::Eq) => l.is_null(),
                (None, None, Op::Ne) => false,
                (None, Some(r), Op::Ne) => !r.is_null(),
                (Some(l), None, Op::Ne) => !l.is_null(),
                (Some(l), Some(r), Op::Eq) => equal(&l, &r),
                (Some(l), Some(r), Op::Ne) => !equal(&l, &r),
                (Some(l), Some(r), Op::Contains) => contains(&l, &r),
                (Some(l), Some(r), cmp) => order(&l, &r).is_some_and(|o| match cmp {
                    Op::Gt => o == Ordering::Greater,
                    Op::Ge => o != Ordering::Less,
                    Op::Lt => o == Ordering::Less,
                    Op::Le => o != Ordering::Greater,
                    _ => false,
                }),
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(value: &str) -> (String, Vec<(String, String)>) {
        (
            value.to_string(),
            vec![("trace".to_string(), "abc-1".to_string())],
        )
    }

    fn check(expr: &str, value: &str) -> bool {
        let (value, headers) = rec(value);
        let view = RecordView {
            detected_format: None,
            key: Some("ord-17"),
            value: Some(&value),
            headers: &headers,
            partition: 2,
            offset: 40,
            timestamp_ms: 1_700_000_000_000,
            decode_error: None,
        };
        Expr::parse(expr).unwrap().matches(&view)
    }

    const ORDER: &str = r#"{"id":"o1","amount":120.5,"status":"PAID","tags":["vip","eu"],"customer":{"tier":"gold","age":"42"},"note":null}"#;

    #[test]
    fn compares_fields_numbers_and_text() {
        assert!(check(r#"$.amount > 100 && $.status == "PAID""#, ORDER));
        assert!(!check(r#"$.amount > 200 || $.status = 'NEW'"#, ORDER));
        assert!(check("$.customer.age >= 40", ORDER)); // numeric string
        assert!(check(r#"$.customer["tier"] == "gold""#, ORDER));
        assert!(check(
            r#"$.tags[1] == "eu" and $.tags contains "VIP" or false"#,
            ORDER
        ));
        assert!(check(r#"$.tags contains "vip""#, ORDER));
        assert!(check(r#"$.id =~ "^O\d""#, ORDER));
        assert!(check("!($.amount < 100)", ORDER));
        assert!(check("not $.missing", ORDER));
    }

    #[test]
    fn regex_ignores_case_unless_the_pattern_turns_it_off() {
        let upper = r#"{"status":"ERROR"}"#;
        let lower = r#"{"status":"error"}"#;
        assert!(check(r#"$.status =~ "ERROR""#, upper));
        assert!(check(r#"$.status =~ "ERROR""#, lower));
        assert!(check(r#"$.status =~ "(?-i)ERROR""#, upper));
        assert!(!check(r#"$.status =~ "(?-i)ERROR""#, lower));
        assert!(check(r#"$.status =~ "(?-i)^error$""#, lower));
    }

    #[test]
    fn numbers_and_numeric_field_names() {
        let doc = r#"{"0":"zero","2fa":true,"rate":0.001,"tags":["Été"]}"#;
        assert!(check(r#"$.0 == "zero""#, doc));
        assert!(check("$.2fa", doc));
        assert!(check("$.rate == 1e-3 && $.rate < 1E+0", doc));
        assert!(check(r#"$.tags contains "éTÉ""#, doc));
    }

    #[test]
    fn existence_null_and_truthiness() {
        assert!(check("$.note exists", ORDER));
        assert!(check("$.note == null", ORDER));
        assert!(check("$.missing == null", ORDER));
        assert!(!check("$.missing exists", ORDER));
        assert!(!check("$.note", ORDER));
        assert!(check("$.amount", ORDER));
    }

    #[test]
    fn repeated_header_resolves_to_the_last_value() {
        // Same rule as `--header-filter`: of a repeated key the last one counts.
        let headers = vec![
            ("x".to_string(), "first".to_string()),
            ("x".to_string(), "last".to_string()),
        ];
        let view = RecordView {
            detected_format: None,
            key: None,
            value: Some("{}"),
            headers: &headers,
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        assert!(Expr::parse(r#"headers.x == "last""#)
            .unwrap()
            .matches(&view));
        assert!(!Expr::parse(r#"headers.x == "first""#)
            .unwrap()
            .matches(&view));
    }

    #[test]
    fn record_fields_and_plain_text_values() {
        assert!(check(
            r#"key =~ "^ord-" && partition == 2 && offset >= 40"#,
            ORDER
        ));
        assert!(check("timestamp > 1600000000000", ORDER));
        assert!(check(r#"headers.trace == "abc-1""#, ORDER));
        assert!(!check("headers.missing exists", ORDER));
        assert!(check(r#"$ contains "error""#, "disk error on node 3"));
        assert!(!check("$.level", "plain text"));
    }

    #[test]
    fn reports_bad_expressions() {
        for bad in [
            "$.a >",
            "$.a == \"x",
            "$.a =~ 3",
            "colour == 1",
            "$.a [",
            "($.a",
        ] {
            assert!(Expr::parse(bad).is_err(), "{bad}");
        }
        assert!(is_expression("  $.a"));
        assert!(is_expression("$ contains \"x\""));
        assert!(!is_expression("error"));
        assert!(!is_expression("$100"));
        assert!(!is_expression("$USD"));
        assert!(is_expression("?$.a > 1"));
        assert!(is_expression(r#"key =~ "^eu-""#));
        assert!(is_expression("partition==2"));
        assert!(is_expression("headers.trace-id exists"));
        assert!(is_expression(r#"key contains "x""#));
        assert!(!is_expression("key rotation failed"));
        assert!(!is_expression("partition"));
        assert!(!is_expression("headers. exists"));
        assert!(!is_expression("offset existsx"));
        assert_eq!(expression_text("  ?key == \"a\""), "key == \"a\"");
    }

    #[test]
    fn lenient_lexing_matches_strict_on_valid_text_and_keeps_spans() {
        for text in [
            r#"$.amount > 100 && $.status == "PAID""#,
            r#"$.customer["tier"] == 'gold' || !(key =~ "^o\d")"#,
            "$.a.0 >= -1.5e3 and headers.x-trace exists",
            "$.주문.금액 > 1",
        ] {
            let (strict, err) = lex(text, LexMode::Strict);
            assert!(err.is_none(), "{text}");
            assert_eq!(
                lex(text, LexMode::Lenient),
                (strict.clone(), None),
                "{text}"
            );
            for t in &strict {
                assert!(text.get(t.span.clone()).is_some(), "{text}: {:?}", t.span);
            }
        }
        // Spans are byte offsets, also after multi-byte names.
        let text = "$.주문 == 'x";
        let (tokens, err) = lex(text, LexMode::Lenient);
        assert!(err.is_none());
        assert_eq!(tokens[2].token, Token::Ident("주문".into()));
        assert_eq!(&text[tokens[2].span.clone()], "주문");
        assert_eq!(
            tokens[4].token,
            Token::PartialStr {
                quote: '\'',
                text: "x".into()
            }
        );
        assert_eq!(tokens[4].span, 12..text.len());
        assert!(lex(text, LexMode::Strict).1.is_some());
        let (tokens, _) = lex("$.a # 1e999 == 1", LexMode::Lenient);
        assert_eq!(tokens[3].token, Token::Unknown("#".into()));
        assert_eq!(tokens[4].token, Token::Unknown("1e999".into()));
        assert_eq!(tokens[5].token, Token::Op("=="));
        let (tokens, err) = lex("$.a # 1", LexMode::Strict);
        assert_eq!(tokens.len(), 3);
        assert!(err.is_some_and(|e| e.contains("'#'")));
    }

    // These run on the normal test thread on purpose: before the limits,
    // each input overflowed the stack (a crash under panic = "abort").
    #[test]
    fn refuses_deep_nesting_without_overflowing() {
        let deep_parens = format!("{}$.a{}", "(".repeat(1000), ")".repeat(1000));
        let err = Expr::parse(&deep_parens).unwrap_err();
        assert!(err.contains("nests too deeply"), "{err}");
        let deep_nots = format!("{}$.a", "!".repeat(1000));
        assert!(Expr::parse(&deep_nots).unwrap_err().contains("too deeply"));
        let deep_words = format!("{}$.a", "not ".repeat(1000));
        assert!(Expr::parse(&deep_words).is_err());

        let ok = format!("{}$.a{}", "(".repeat(MAX_DEPTH), ")".repeat(MAX_DEPTH));
        assert!(check(&ok, r#"{"a":1}"#));
        assert!(check(
            &format!("{}$.a", "!".repeat(MAX_DEPTH)),
            r#"{"a":1}"#
        ));
    }

    #[test]
    fn long_chains_evaluate_iteratively_and_are_capped() {
        let chain = format!("$.a{}", " || $.a".repeat(999));
        assert!(!check(&chain, r#"{"a":0}"#));
        assert!(check(&format!("{chain} || $.b"), r#"{"a":0,"b":1}"#));
        let chain = format!("$.a{}", " && $.a".repeat(999));
        assert!(check(&chain, r#"{"a":1}"#));

        let too_long = format!("$.a{}", " || $.a".repeat(5000));
        assert!(Expr::parse(&too_long).unwrap_err().contains("too long"));
        let too_many = format!("$.a{}", "||$.a".repeat(MAX_TERMS));
        assert!(Expr::parse(&too_many)
            .unwrap_err()
            .contains("too many terms"));
    }

    #[test]
    fn large_integers_compare_exactly() {
        let doc = r#"{"id":9007199254740993,"big":18446744073709551615,"neg":-9007199254740993,"s":"9007199254740993"}"#;
        assert!(!check("$.id == 9007199254740992", doc));
        assert!(check("$.id == 9007199254740993", doc));
        assert!(check("$.id > 9007199254740992", doc));
        assert!(check("$.id != 9007199254740992", doc));
        assert!(check("$.big == 18446744073709551615", doc));
        assert!(check("$.big > 18446744073709551614", doc));
        assert!(check("$.neg < -9007199254740992", doc));
        assert!(check("$.s == 9007199254740993", doc));
        assert!(!check("$.s == 9007199254740992", doc));
        // Mixed integer/float still compares numerically.
        assert!(check("$.id > 1.5", doc));
        assert!(check("$.x == 2.0", r#"{"x":2}"#));
        assert!(check("$.items[1.0] == 5", r#"{"items":[4,5]}"#));
        assert!(Expr::parse("$.a == 1e999").is_err());
    }

    #[test]
    fn matches_parsed_reads_the_given_value_not_the_text() {
        let headers = Vec::new();
        let view = RecordView {
            detected_format: None,
            key: Some("k"),
            value: Some(r#"{"amount":5}"#),
            headers: &headers,
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        let changed = serde_json::json!({"amount": 500});
        let expr = Expr::parse("$.amount > 100").unwrap();
        assert!(!expr.matches(&view));
        assert!(expr.matches_parsed(&view, Some(&changed)));
        // Not JSON: paths find nothing, `$` is the text.
        assert!(!expr.matches_parsed(&view, None));
        let text = Expr::parse(r#"$ contains "amount""#).unwrap();
        assert!(text.matches_parsed(&view, None));
    }

    #[test]
    fn decode_error_fields() {
        let headers = Vec::new();
        let view = |decode_error| RecordView {
            detected_format: None,
            key: None,
            value: Some("raw"),
            headers: &headers,
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error,
        };
        let failed = view(Some(DecodeFailure {
            message: "value: decode failed: bad varint",
            poison: true,
        }));
        let fine = view(None);
        let test = |expr: &str, record: &RecordView| Expr::parse(expr).unwrap().matches(record);
        // A key that did not decode, or a registry timeout: the message is
        // there, but it is not a poison record.
        let transient = view(Some(DecodeFailure {
            message: "key: lookup failed: timed out",
            poison: false,
        }));
        assert!(!test("decode_error", &transient));
        assert!(test("not decode_error", &transient));
        assert!(test("decode_error_message exists", &transient));
        assert!(test(
            r#"decode_error_message contains "timed out""#,
            &transient
        ));
        for (expr, on_failed, on_fine) in [
            ("decode_error", true, false),
            ("not decode_error", false, true),
            ("!decode_error", false, true),
            ("decode_error == true", true, false),
            ("decode_error == false", false, true),
            ("DECODE_ERROR", true, false),
            ("decode_error_message exists", true, false),
            ("decode_error_message", true, false),
            (r#"decode_error_message contains "varint""#, true, false),
            (r#"decode_error_message =~ "^value: ""#, true, false),
            ("decode_error && partition == 0", true, false),
        ] {
            assert_eq!(test(expr, &failed), on_failed, "{expr} on a failed record");
            assert_eq!(test(expr, &fine), on_fine, "{expr} on a decoded record");
        }
        assert!(is_expression("decode_error == true"));
        assert!(is_expression("decode_error_message contains \"x\""));
        // Bare words stay search text in the search box (`--where` takes
        // them as expressions anyway).
        assert!(!is_expression("decode_error"));
        assert!(Expr::parse("decode_errors")
            .unwrap_err()
            .contains("decode_error"));
    }

    /// A record with `value` and the usual key, headers and timestamp.
    fn view<'a>(value: &'a str, headers: &'a [(String, String)]) -> RecordView<'a> {
        RecordView {
            detected_format: None,
            key: Some("ord-17"),
            value: Some(value),
            headers,
            partition: 2,
            offset: 40,
            timestamp_ms: 1_700_000_000_000,
            decode_error: None,
        }
    }

    /// `expr` against `value` with `now()` at `now`.
    fn check_at(expr: &str, value: &str, now: i64) -> bool {
        let headers = vec![("trace".to_string(), "abc-1".to_string())];
        let record = view(value, &headers);
        let parsed: Option<Value> = serde_json::from_str(value).ok();
        Expr::parse(expr)
            .unwrap_or_else(|e| panic!("{expr}: {e}"))
            .matches_at(&record, parsed.as_ref(), now)
    }

    fn value_of(expr: &str, value: &str) -> Option<Value> {
        let headers = Vec::new();
        Expr::parse_value(expr)
            .unwrap_or_else(|e| panic!("{expr}: {e}"))
            .eval_record(&view(value, &headers))
    }

    const NUMS: &str = r#"{"a":5,"b":2,"a-b":1,"n":-5,"price":12.5,"qty":4,"s":" x ","big":9223372036854775807,"status":"PAID","num":"42"}"#;

    #[test]
    fn arithmetic_follows_precedence_and_checks_types() {
        for expr in [
            "$.price * $.qty == 50",
            "$.a + 1 == 6",
            "1 + 2 * 3 == 7",
            "(1 + 2) * 3 == 9",
            "($.a + 1) * 2 == 12",
            "2 * ($.a - $.b) == 6",
            "$.a - $.b - 1 == 2",
            "-$.a == -5",
            "- $.a == -5",
            "$.a - -1 == 6",
            "10 / 4 == 2.5",
            "$.a / $.b == 2.5",
            "10 % 3 == 1",
            "7.5 % 2 == 1.5",
            "$.num + 1 == 43",
            "$.n * $.n == 25",
            "$.big - 1 == 9223372036854775806",
            "$.big + 1 == 9223372036854775808",
            "abs($.a - 200) > 190",
        ] {
            assert!(check(expr, NUMS), "{expr}");
        }
        // Missing: division by zero, overflow, a non-number operand.
        for expr in [
            "7 / 0",
            "7 % 0",
            "7.5 % 0",
            "$.big * $.big",
            "18446744073709551615 + 1",
            "-9223372036854775807 - 9223372036854775807 - 9223372036854775807",
            "$.status + 1",
            "$.missing + 1",
            "true + 1",
        ] {
            assert!(!check(&format!("{expr} exists"), NUMS), "{expr}");
            assert!(!check(&format!("{expr} > 0"), NUMS), "{expr}");
            assert!(!check(&format!("{expr} < 0"), NUMS), "{expr}");
            assert!(!check(&format!("{expr} == 1"), NUMS), "{expr}");
        }
        // An integer string beyond i64/u64 computes as a float, like the
        // same number in JSON, instead of going missing.
        let huge = r#"{"s":"100000000000000000000000","j":100000000000000000000000}"#;
        for expr in [
            "$.s + 0 == 1e23",
            "$.j + 0 == 1e23",
            "number($.s) == 1e23",
            "number($.s) == number($.j)",
            "-$.s == -1e23",
            "abs(-$.s) == 1e23",
            "$.s / 1e23 == 1",
        ] {
            assert!(check(expr, huge), "{expr}");
        }
        assert!(!check("int($.s) exists", huge));
        // Long sums are flat and evaluate without deep recursion.
        let sum = format!("1{}", " + 1".repeat(999));
        assert!(check(&format!("{sum} == 1000"), "{}"));
    }

    #[test]
    fn minus_subtracts_only_after_an_operand() {
        // `$.a-b` is still the field `a-b`.
        assert!(check("$.a-b == 1", NUMS));
        assert!(check("$.a - $.b == 3", NUMS));
        assert!(check("$.a -$.b == 3", NUMS));
        assert!(check("$.a -1 == 4", NUMS));
        assert!(check("($.a)-1 == 4", NUMS));
        assert!(check("$.n == -5 && $.n > -10 && -5 < 0", NUMS));
        assert!(check("$.n contains -5", NUMS));
        assert!(check("timestamp-5m == 1699999700000", NUMS));
        assert!(check("offset-40 == 0", NUMS));
        let (tokens, err) = lex("$.a-b > -1", LexMode::Strict);
        assert!(err.is_none());
        let tokens: Vec<Token> = tokens.into_iter().map(|t| t.token).collect();
        assert_eq!(
            tokens,
            [
                Token::Dollar,
                Token::Dot,
                Token::Ident("a-b".into()),
                Token::Op(">"),
                Token::Num((-1).into())
            ]
        );
        assert!(Expr::parse("$.a[-1]").is_err());
    }

    #[test]
    fn durations_are_milliseconds() {
        for expr in [
            "500ms == 500",
            "30s == 30000",
            "5m == 300000",
            "2h == 7200000",
            "1d == 86400000",
            "-5m == -300000",
            "1h - 30m == 30m",
            // A unit ends at a `-`, which then subtracts.
            "1d-1 == 86399999",
            "2h-30m-30m == 1h",
            "1s+1ms == 1001",
        ] {
            assert!(check(expr, "{}"), "{expr}");
        }
        for bad in ["5min", "1.5h", "99999999999999999d", "1e3s"] {
            assert!(Expr::parse(&format!("{bad} > 0")).is_err(), "{bad}");
        }
        // After a dot it is a field name.
        assert!(check("$.5m == 1", r#"{"5m":1}"#));
    }

    #[test]
    fn now_is_fixed_per_evaluation() {
        let ts = 1_700_000_000_000;
        assert!(check_at("timestamp > now() - 5m", "{}", ts + 60_000));
        assert!(!check_at("timestamp > now() - 5m", "{}", ts + 600_000));
        assert!(check_at("now()-timestamp == 1000", "{}", ts + 1_000));
        assert!(check_at("timestamp > now()-5m-30s", "{}", ts + 320_000));
        assert!(!check_at("timestamp > now()-5m-30s", "{}", ts + 340_000));
        assert!(check_at("now() == now()", "{}", 7));
        // The clock: some time after 2024.
        assert!(check(r#"now() > ts("2024-01-01T00:00:00Z")"#, "{}"));
        let headers = Vec::new();
        let now = Expr::parse_value("now()").unwrap();
        assert_eq!(now.eval(&view("{}", &headers), None, 42), Some(42.into()));
    }

    #[test]
    fn functions() {
        let doc = r#"{"s":" Hello ","tags":["vip","eu"],"customer":{"age":"42"},"amount":120.5,"at":"2024-05-01T21:00:00+09:00","n":null,"o":{"a":1,"b":2}}"#;
        for expr in [
            r#"upper(key) == "ORD-17""#,
            r#"lower(upper(key)) == "ord-17""#,
            r#"LOWER(key) == "ord-17""#,
            r#"trim($.s) == "Hello""#,
            r#"lower(trim($.s)) == "hello""#,
            "len($.tags) == 2",
            "len($.o) == 2",
            r#"len("héllo") == 5"#,
            "len(trim($.s)) > 4",
            r#"starts_with(key, "ord")"#,
            r#"!starts_with(key, "ORD")"#,
            r#"ends_with(key, "-17")"#,
            r#"contains($.tags, "VIP")"#,
            r#"contains(key, "D-1")"#,
            r#"matches(key, "^ORD-\d+$")"#,
            r#"!matches(key, "(?-i)^ORD")"#,
            "number($.customer.age) + 1 == 43",
            "number($.customer.age) == 42",
            "int(12.9) == 12",
            r#"int("-3.7") == -3"#,
            r#"string($.amount) == "120.5""#,
            "string(partition) == '2'",
            "abs(-5) == 5",
            "abs(-2.5) == 2.5",
            r#"coalesce($.missing, $.n, $.tags[0]) == "vip""#,
            "!coalesce($.missing, $.n) exists",
            r#"ts("2024-05-01T12:00:00Z") == 1714564800000"#,
            "ts($.at) == ts('2024-05-01T12:00:00Z')",
            "ts($.at) == 1714564800000",
            "ts(5) == 5",
            "timestamp > ts('2023-01-01T00:00:00Z')",
            r#"len(headers.trace) == 5 && lower(headers.trace) contains "abc""#,
        ] {
            assert!(check(expr, doc), "{expr}");
        }
        // Unsuitable arguments make the value missing.
        for expr in [
            "lower($.tags)",
            "len(5)",
            "number(true)",
            "int($.tags)",
            "abs('x')",
            "ts($.s)",
            "ts($.tags)",
            "lower($.missing)",
            "starts_with($.missing, 'a')",
        ] {
            assert!(!check(&format!("{expr} exists"), doc), "{expr}");
        }
    }

    #[test]
    fn functions_are_checked_when_parsed() {
        for (bad, says) in [
            ("lower()", "takes 1 argument"),
            ("lower(key, key)", "takes 1 argument"),
            ("now(1)", "no arguments"),
            ("starts_with(key)", "2 arguments"),
            ("coalesce()", "at least 1"),
            ("matches(key, $.p)", "quoted pattern"),
            (r#"matches(key, "(")"#, "Invalid pattern"),
            (r#"ts("yesterday")"#, "RFC 3339"),
            ("frobnicate(key)", "Unknown function"),
            ("lower", "is a function"),
            ("lower(key", "Expected ','"),
            ("lower(key,)", "Unexpected ')'"),
            ("$.a +", "ends too early"),
            ("* 3", "Unexpected '*'"),
            ("($.a > 1) + 1", "cannot be compared"),
            (r#"$.a =~ "x" + "y""#, "quoted pattern"),
        ] {
            let err = Expr::parse(bad).unwrap_err();
            assert!(err.contains(says), "{bad}: {err}");
        }
        let deep_calls = format!("{}key{}", "lower(".repeat(100), ")".repeat(100));
        assert!(Expr::parse(&deep_calls).unwrap_err().contains("too deeply"));
        let ok_calls = format!("{}key{}", "lower(".repeat(MAX_DEPTH), ")".repeat(MAX_DEPTH));
        assert!(check(&format!("{ok_calls} == 'ord-17'"), "{}"));
        let deep_minus = format!("{}1", "- ".repeat(1000));
        assert!(Expr::parse(&deep_minus).unwrap_err().contains("too deeply"));
        let many = format!("$.a{}", " + 1".repeat(MAX_TERMS + 1));
        assert!(Expr::parse(&many).unwrap_err().contains("too many terms"));
        let many_calls = format!("len(key){}", " + len(key)".repeat(MAX_TERMS / 2));
        assert!(Expr::parse(&many_calls)
            .unwrap_err()
            .contains("too many terms"));
    }

    #[test]
    fn patterns_share_one_size_budget() {
        // About 0.9 MB each compiled (Unicode \w, case-insensitive).
        let one = pattern_size(r"\w{50}", usize::MAX).unwrap();
        let fit = MAX_REGEX_BYTES / one;
        assert!((2..20).contains(&fit), "{one}");
        // `=~` and matches() draw on the same budget.
        let terms = |n: usize| -> String {
            (0..n)
                .map(|i| {
                    if i % 2 == 0 {
                        r#"key =~ "\w{50}""#
                    } else {
                        r#"matches(key, "\w{50}")"#
                    }
                })
                .collect::<Vec<_>>()
                .join(" || ")
        };
        assert!(Expr::parse(&terms(fit)).is_ok());
        assert!(Expr::parse_value(r#"matches(key, "\w{50}")"#).is_ok());
        let err = Expr::parse(&terms(fit + 1)).unwrap_err();
        assert!(
            err.contains("patterns in the expression are too large"),
            "{err}"
        );
        // Small patterns stay cheap: hundreds of them fit.
        let small = vec![r#"key =~ "^ord-\d+$""#; 300].join(" || ");
        assert!(Expr::parse(&small).is_ok());
        // A single pattern over the budget is refused too.
        let err = Expr::parse(r#"key =~ "\w{300}""#).unwrap_err();
        assert!(err.contains("too large"), "{err}");
    }

    #[test]
    fn matches_now_fixes_or_reads_the_clock() {
        let headers = Vec::new();
        let record = view("{\"a\":1}", &headers);
        let ts = record.timestamp_ms;
        let expr = Expr::parse("timestamp > now() - 5m && $.a == 1").unwrap();
        assert!(expr.matches_now(&record, Some(ts + 60_000)));
        assert!(!expr.matches_now(&record, Some(ts + 600_000)));
        // The clock: years after the record's 2023 timestamp.
        assert!(!expr.matches_now(&record, None));
    }

    #[test]
    fn function_names_start_expressions() {
        assert!(is_expression(r#"lower(key) == "a""#));
        assert!(is_expression("len($.items) > 2"));
        assert!(is_expression("now()"));
        assert!(is_expression("  starts_with(key, 'a')"));
        assert!(!is_expression("lower case letters"));
        assert!(!is_expression("frobnicate(key)"));
        assert!(!is_expression("len"));
        // Matched as written: text such as Java's `String(` stays search text.
        assert!(!is_expression("String(bytes)"));
        assert!(!is_expression("Number(42)"));
        assert!(!is_expression("LOWER(key)"));
        assert_eq!(record_field("OFFSET").map(|f| f.name), Some("offset"));
        assert_eq!(function_named("Lower").map(|f| f.arity()), Some((1, 1)));
    }

    #[test]
    fn try_evaluation_distinguishes_missing_and_errors() {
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
        let json = serde_json::json!({"bad": "bad"});
        for (expression, message) in [
            ("1 / 0", "division by zero"),
            ("1 % 0", "division by zero"),
            ("1 + true", "expected a number"),
            ("len(1)", "invalid function argument"),
            ("ts($.bad)", "invalid function argument"),
            ("18446744073709551615 + 1", "numeric overflow"),
        ] {
            let expr = Expr::parse_value(expression).unwrap();
            assert_eq!(
                expr.try_eval(&record, Some(&json), 0)
                    .unwrap_err()
                    .to_string(),
                message,
                "{expression}"
            );
            assert_eq!(expr.eval(&record, Some(&json), 0), None);
        }
        let missing = Expr::parse_value("$.absent + 1").unwrap();
        assert_eq!(missing.try_eval(&record, Some(&json), 0), Ok(None));
        let fallback = Expr::parse_value("coalesce(1 / 0, 3)").unwrap();
        assert_eq!(
            fallback.try_eval(&record, Some(&json), 0),
            Ok(Some(Value::from(3)))
        );
    }

    #[test]
    fn try_eval_matches_the_legacy_evaluation_and_classifies_more_errors() {
        let record = RecordView {
            detected_format: None,
            key: Some("k"),
            value: Some("{}"),
            headers: &[],
            partition: 0,
            offset: 0,
            timestamp_ms: 0,
            decode_error: None,
        };
        let json = serde_json::json!({
            "n": 4, "s": "text", "f": 1.5, "nul": null, "arr": [1, 2], "big": "99999999999999999999"
        });
        let mut errors = 0;
        let mut missing = 0;
        for expression in [
            "$.n + $.s",
            "$.n * 2",
            "-$.s",
            "-$.absent",
            "-$.n",
            "-18446744073709551615",
            "$.n / 0",
            "$.f % 0",
            "$.n % 0.0",
            "$.absent / 0",
            "1e308 * 10",
            "$.big + 1",
            "lower($.n)",
            "lower($.nul)",
            "lower($.arr)",
            "len($.n)",
            "len($.arr)",
            "abs($.s)",
            "int($.s)",
            "int(1e30)",
            "number($.s)",
            "ts($.f)",
            "starts_with($.s, $.arr)",
            "contains($.arr, 2)",
            "string($.arr)",
            "now()",
            "matches($.absent, \"x\")",
            "matches($.n, \"4\")",
            "matches($.arr, \"1\")",
            "coalesce($.absent, 1 / 0, $.n)",
            "coalesce($.absent, 1 / 0)",
            "coalesce($.nul, $.s)",
            "coalesce(1 / 0)",
            "lower($.s) + 1",
            "1 + $.absent / 0",
            "upper(1 / 0)",
            "upper($.absent)",
            "$.n + 1 + $.s",
            "key",
            "$.arr[1]",
            "$.arr[5]",
        ] {
            let expr = Expr::parse_value(expression).unwrap();
            let legacy = Ctx::new(&record, Some(Some(&json)), Some(7)).value(&expr.0);
            let result = expr.try_eval(&record, Some(&json), 7);
            assert_eq!(result.clone().ok().flatten(), legacy, "{expression}");
            assert_eq!(expr.eval(&record, Some(&json), 7), legacy, "{expression}");
            match result {
                Err(_) => errors += 1,
                Ok(None) => missing += 1,
                Ok(Some(_)) => {}
            }
        }
        assert!(errors > 10 && missing > 3, "{errors} {missing}");
        let message = |expression: &str| {
            Expr::parse_value(expression)
                .unwrap()
                .try_eval(&record, Some(&json), 0)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(message("-$.s"), "expected a number");
        assert_eq!(
            message("-9223372036854775808 * 2 * 2 * 2 * 2 * 2 * 2 * 2 * 2 * 2"),
            "numeric overflow"
        );
        assert_eq!(message("1e308 * 10"), "numeric overflow");
        assert_eq!(message("$.n % 0.0"), "division by zero");
        assert_eq!(message("abs($.s)"), "invalid function argument");
        assert_eq!(message("int(1e30)"), "invalid function argument");
        assert_eq!(message("1 + $.s"), "expected a number");
        // A bad regex is rejected when the expression is parsed, not evaluated.
        assert!(Expr::parse_value("matches($.s, \"(\")").is_err());
        let all_errors = Expr::parse_value("coalesce(1 / 0, -$.s)").unwrap();
        assert_eq!(all_errors.try_eval(&record, Some(&json), 0), Ok(None));
        // Without JSON, paths are missing rather than errors.
        let path = Expr::parse_value("$.n + 1").unwrap();
        assert_eq!(path.try_eval(&record, None, 0), Ok(None));
    }

    #[test]
    fn value_expressions_compute_columns() {
        assert_eq!(value_of("$.price * $.qty", NUMS), Some(50.0.into()));
        assert_eq!(value_of("$.a * $.qty", NUMS), Some(20.into()));
        assert_eq!(value_of("lower(key)", NUMS), Some("ord-17".into()));
        assert_eq!(value_of("$.missing", NUMS), None);
        assert_eq!(value_of("$.a / 0", NUMS), None);
        assert_eq!(value_of("$", "plain"), Some("plain".into()));
        assert_eq!(value_of("partition + 1", NUMS), Some(3.into()));
        assert_eq!(
            value_of("matches($.status, '^pa')", NUMS),
            Some(Value::Bool(true))
        );
        for bad in ["$.a > 1", "$.a && $.b", "", "$.a exists"] {
            assert!(Expr::parse_value(bad).is_err(), "{bad}");
        }
        // A caller-parsed value is read instead of the text.
        let headers = Vec::new();
        let changed = serde_json::json!({"a": 9});
        let a = Expr::parse_value("$.a").unwrap();
        assert_eq!(
            a.eval(&view(NUMS, &headers), Some(&changed), 0),
            Some(9.into())
        );
    }

    #[test]
    fn compare_values_is_a_total_order() {
        use serde_json::json;
        let values = vec![
            json!(null),
            json!(true),
            json!(false),
            json!(10),
            json!(9),
            json!("10"),
            json!("9"),
            json!(9.5),
            json!(-0.0),
            json!(0),
            json!(0.0),
            json!(9007199254740993u64),
            json!(9007199254740992.0),
            json!("9007199254740993"),
            json!(18446744073709551615u64),
            json!(1e300),
            json!(-1e300),
            json!("apple"),
            json!("Apple"),
            json!("nan"),
            json!("inf"),
            json!(" 7 "),
            json!([1, 2]),
            json!([1]),
            json!({"a": 1}),
            json!({}),
        ];
        // Antisymmetric and transitive over every pair and triple.
        for a in &values {
            assert_eq!(compare_values(a, a), Ordering::Equal, "{a}");
            for b in &values {
                assert_eq!(
                    compare_values(a, b),
                    compare_values(b, a).reverse(),
                    "{a} {b}"
                );
                for c in &values {
                    if compare_values(a, b) != Ordering::Greater
                        && compare_values(b, c) != Ordering::Greater
                    {
                        assert_ne!(compare_values(a, c), Ordering::Greater, "{a} {b} {c}");
                    }
                }
            }
        }
        let mut sorted = values.clone();
        sorted.sort_by(compare_values);
        let at = |v: Value| sorted.iter().position(|x| *x == v).unwrap();
        assert_eq!(sorted[0], json!(null));
        assert!(at(json!(false)) < at(json!(true)) && at(json!(true)) < at(json!(-1e300)));
        assert!(at(json!(9)) < at(json!("9")) && at(json!("9")) < at(json!(9.5)));
        assert!(at(json!(9.5)) < at(json!(10)) && at(json!(10)) < at(json!("10")));
        assert!(at(json!(9007199254740992.0)) < at(json!(9007199254740993u64)));
        assert!(at(json!(1e300)) < at(json!("Apple")));
        assert!(at(json!("Apple")) < at(json!("apple")));
        assert!(at(json!("apple")) < at(json!([1, 2])) && at(json!([1])) < at(json!({})));
    }

    /// Random token soup must never panic in the lexer, parser or evaluator.
    #[test]
    fn random_input_never_panics() {
        const PARTS: &[&str] = &[
            "$",
            ".",
            "a",
            "b",
            "[",
            "]",
            "0",
            "-1",
            "(",
            ")",
            ",",
            " ",
            "-",
            "+",
            "*",
            "/",
            "%",
            "==",
            "!=",
            ">",
            "<=",
            "=~",
            "!",
            "&&",
            "||",
            "and",
            "not",
            "contains",
            "exists",
            "\"x\"",
            "'(?-i)X'",
            "\"(\"",
            "5m",
            "500ms",
            "1e999",
            "9223372036854775807",
            "18446744073709551615",
            "1.5",
            "key",
            "partition",
            "timestamp",
            "headers.trace",
            "decode_error",
            "lower(",
            "len(",
            "matches(",
            "ts(",
            "'2024-05-01T00:00:00Z'",
            "coalesce(",
            "now()",
            "int(",
            "abs(",
            "number(",
            "\"",
            "'",
            "\\",
            "주",
            "#",
            "?",
        ];
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let doc = r#"{"a":[1,"x",{"b":2}],"b":9223372036854775807,"x":"X"}"#;
        let parsed: Value = serde_json::from_str(doc).unwrap();
        let headers = vec![("trace".to_string(), "t".to_string())];
        let record = view(doc, &headers);
        for _ in 0..4000 {
            let len = (next() % 14) as usize;
            let text: String = (0..len)
                .map(|_| PARTS[(next() % PARTS.len() as u64) as usize])
                .collect();
            let _ = lex(&text, LexMode::Lenient);
            if let Ok(expr) = Expr::parse(&text) {
                let _ = expr.matches_at(&record, Some(&parsed), 0);
                let _ = expr.matches_at(&record, None, i64::MAX);
                let _ = expr.matches(&record);
            }
            if let Ok(value) = Expr::parse_value(&text) {
                let _ = value.eval(&record, Some(&parsed), i64::MIN);
                let _ = value.eval_record(&record);
            }
        }
    }
}
