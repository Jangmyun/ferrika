//! Custom masking rules from the company policy (`rules.mask_rules`, policy
//! pack v3): parsing and checking them ([`MaskRules::compile`]), matching
//! them against JSON paths and header names, and what each action does to a
//! value. The traversal that applies them together with the built-in
//! detection is in the parent module.

use regex::{Regex, RegexBuilder};
use serde::Serialize;
use serde_json::Value;

use crate::model::policy::{MaskAction, MaskRuleSpec};

/// Most rules one policy may carry.
pub const MAX_MASK_RULES: usize = 200;
/// Longest rule id, in characters.
pub const MAX_RULE_ID_LEN: usize = 64;
/// Longest `pattern`, in bytes.
pub const MAX_PATTERN_LEN: usize = 1000;
/// Longest `field`, in bytes.
pub const MAX_FIELD_LEN: usize = 256;
/// Most segments in a `field` path.
pub const MAX_PATH_SEGMENTS: usize = 32;
/// Longest `replace` text, in characters.
pub const MAX_REPLACE_LEN: usize = 256;
/// Longest `note`, in characters.
pub const MAX_NOTE_LEN: usize = 500;
/// Largest `keep_last`.
pub const MAX_KEEP_LAST: u32 = 64;
/// Compiled program size limit of one pattern. Rust regexes run in linear
/// time, so this bounds memory, not run time.
const REGEX_SIZE_LIMIT: usize = 256 * 1024;
/// Lazy DFA cache limit of one pattern.
const REGEX_DFA_SIZE_LIMIT: usize = 1024 * 1024;

/// One segment of a `field` path.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    /// An object key, matched exactly.
    Key(String),
    /// `*`: any one key.
    Any,
    /// `**`: any number of keys, none included.
    AnyDepth,
}

/// Where a rule applies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    /// No `field`: every text value (pattern rules only).
    Anywhere,
    /// A JSON path in a record key or payload; `$` alone is the document.
    Path(Vec<Segment>),
    /// A header name glob, lowercase (`*` matches any run of characters).
    Header(String),
}

#[derive(Debug, Clone)]
struct Rule {
    id: String,
    target: Target,
    pattern: Option<Regex>,
    action: MaskAction,
}

/// A policy's masking rules, checked and compiled. The default is no rules.
#[derive(Debug, Clone, Default)]
pub struct MaskRules {
    rules: Vec<Rule>,
}

/// One place a custom rule changed. `original` is the raw text the rule
/// replaced (a whole value, or one pattern match): it is record data, so
/// callers show it only where the user may see unmasked records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuleHit {
    pub rule_id: String,
    /// `$.customer.email`, `$` (a whole text payload) or `header:x-card`.
    pub location: String,
    #[serde(skip)]
    pub original: String,
}

impl MaskRules {
    /// Checks and compiles `specs`. The error names the rule and what is
    /// wrong; a policy with such a rule is invalid (fail closed).
    pub fn compile(specs: &[MaskRuleSpec]) -> Result<Self, String> {
        if specs.len() > MAX_MASK_RULES {
            return Err(format!(
                "mask_rules has {} rules; at most {MAX_MASK_RULES} are allowed",
                specs.len()
            ));
        }
        let mut rules: Vec<Rule> = Vec::with_capacity(specs.len());
        for spec in specs {
            let rule = compile_rule(spec)?;
            if rules.iter().any(|r| r.id == rule.id) {
                return Err(format!("mask rule id '{}' is used twice", rule.id));
            }
            rules.push(rule);
        }
        Ok(Self { rules })
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// The rule ids in policy order.
    pub fn ids(&self) -> impl Iterator<Item = &str> {
        self.rules.iter().map(|r| r.id.as_str())
    }

    /// Whether any rule is a `keep` rule.
    pub fn has_keep(&self) -> bool {
        self.rules.iter().any(|r| r.action == MaskAction::Keep)
    }

    /// These rules without the `keep` ones: never less masking than with
    /// them (used once a policy with `on_expiry: strictest` has expired).
    pub fn without_keep(&self) -> Self {
        Self {
            rules: self
                .rules
                .iter()
                .filter(|r| r.action != MaskAction::Keep)
                .cloned()
                .collect(),
        }
    }

    /// The first rule without a pattern, other than `keep`, whose path
    /// matches `path` (object keys from the document root; arrays are
    /// passed through). A masking rule wins over a `keep` rule for the same
    /// path whatever their order, so an allowlist cannot cancel it.
    pub(super) fn whole_value_rule(&self, path: &[String]) -> Option<usize> {
        self.rules.iter().position(|r| {
            r.pattern.is_none()
                && r.action != MaskAction::Keep
                && matches!(&r.target, Target::Path(segments) if path_matches(segments, path))
        })
    }

    /// The first `keep` rule whose path matches `path`.
    pub(super) fn keep_rule(&self, path: &[String]) -> Option<usize> {
        self.rules.iter().position(|r| {
            r.action == MaskAction::Keep
                && matches!(&r.target, Target::Path(segments) if path_matches(segments, path))
        })
    }

    /// Pattern rules whose path matches `path`: they apply to the text
    /// values under it.
    pub(super) fn pattern_rules_at(&self, path: &[String]) -> Vec<usize> {
        self.rules
            .iter()
            .enumerate()
            .filter(|(_, r)| {
                r.pattern.is_some()
                    && matches!(&r.target, Target::Path(segments) if path_matches(segments, path))
            })
            .map(|(i, _)| i)
            .collect()
    }

    /// Pattern rules without a `field`: they apply to every text value.
    pub(super) fn pattern_rules_anywhere(&self) -> impl Iterator<Item = usize> + '_ {
        self.rules
            .iter()
            .enumerate()
            .filter_map(|(i, r)| (r.pattern.is_some() && r.target == Target::Anywhere).then_some(i))
    }

    /// The first rule without a pattern for header `name`, a masking rule
    /// before a `keep` rule whatever their order.
    pub(super) fn whole_header_rule(&self, name: &str) -> Option<usize> {
        let name = header_key(name);
        let matches = |r: &Rule| {
            r.pattern.is_none()
                && matches!(&r.target, Target::Header(glob) if glob_matches(glob, &name))
        };
        self.rules
            .iter()
            .position(|r| matches(r) && r.action != MaskAction::Keep)
            .or_else(|| self.rules.iter().position(matches))
    }

    /// Pattern rules for header `name`.
    pub(super) fn header_pattern_rules(&self, name: &str) -> impl Iterator<Item = usize> + '_ {
        let name = header_key(name);
        self.rules.iter().enumerate().filter_map(move |(i, r)| {
            (r.pattern.is_some()
                && matches!(&r.target, Target::Header(glob) if glob_matches(glob, &name)))
            .then_some(i)
        })
    }

    pub(super) fn id(&self, rule: usize) -> &str {
        self.rules.get(rule).map_or("", |r| r.id.as_str())
    }

    pub(super) fn action(&self, rule: usize) -> Option<&MaskAction> {
        self.rules.get(rule).map(|r| &r.action)
    }

    /// `text` with every match of pattern rule `rule` replaced by its
    /// action; `on_match` sees each original match. Empty matches are left
    /// alone, so a pattern such as `a*` cannot insert text everywhere.
    pub(super) fn replace_matches(
        &self,
        rule: usize,
        text: &str,
        mut on_match: impl FnMut(&str),
    ) -> Option<String> {
        let r = self.rules.get(rule)?;
        let re = r.pattern.as_ref()?;
        let mut out = String::new();
        let mut last = 0;
        let mut changed = false;
        for m in re.find_iter(text) {
            if m.as_str().is_empty() {
                continue;
            }
            out.push_str(&text[last..m.start()]);
            out.push_str(&apply_text(&r.action, m.as_str()));
            on_match(m.as_str());
            last = m.end();
            changed = true;
        }
        if !changed {
            return None;
        }
        out.push_str(&text[last..]);
        Some(out)
    }
}

fn compile_rule(spec: &MaskRuleSpec) -> Result<Rule, String> {
    let id = spec.id.as_str();
    let id_chars = id.chars().count();
    if id_chars == 0
        || id_chars > MAX_RULE_ID_LEN
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(format!(
            "mask rule id '{id}' must be 1-{MAX_RULE_ID_LEN} letters, digits, '-', '_' or '.'"
        ));
    }
    let bad = |why: String| format!("mask rule '{id}': {why}");
    if spec.field.is_none() && spec.pattern.is_none() {
        return Err(bad("needs `field`, `pattern` or both".to_string()));
    }
    if let Some(note) = &spec.note {
        if note.chars().count() > MAX_NOTE_LEN {
            return Err(bad(format!(
                "note is longer than {MAX_NOTE_LEN} characters"
            )));
        }
    }
    let target = match &spec.field {
        Some(field) => parse_field(field).map_err(bad)?,
        None => Target::Anywhere,
    };
    let pattern = match &spec.pattern {
        Some(p) => Some(compile_pattern(p).map_err(bad)?),
        None => None,
    };
    match &spec.action {
        MaskAction::Keep => {
            if spec.field.is_none() {
                return Err(bad("`keep` needs a `field`".to_string()));
            }
            if pattern.is_some() {
                return Err(bad("`keep` takes no `pattern`".to_string()));
            }
            // An allowlist for everything (`$`, `**`, `$.*`, `header:*`)
            // would turn the built-in detection off for every record.
            let names_something = match &target {
                Target::Path(segments) => segments.iter().any(|s| matches!(s, Segment::Key(_))),
                Target::Header(glob) => glob.chars().any(|c| c != '*'),
                Target::Anywhere => false,
            };
            if !names_something {
                return Err(bad(
                    "`keep` needs a field that names a key or header, not only wildcards"
                        .to_string(),
                ));
            }
        }
        MaskAction::Replace(with) => {
            let chars = with.chars().count();
            if chars > MAX_REPLACE_LEN {
                return Err(bad(format!(
                    "the replace text is longer than {MAX_REPLACE_LEN} characters"
                )));
            }
            if with.chars().any(char::is_control) {
                return Err(bad("the replace text has a control character".to_string()));
            }
        }
        MaskAction::KeepLast(n) => {
            if *n == 0 || *n > MAX_KEEP_LAST {
                return Err(bad(format!("keep_last must be 1-{MAX_KEEP_LAST}")));
            }
        }
        MaskAction::Remove | MaskAction::Mask | MaskAction::EmailDomainOnly => {}
    }
    Ok(Rule {
        id: id.to_string(),
        target,
        pattern,
        action: spec.action.clone(),
    })
}

fn compile_pattern(pattern: &str) -> Result<Regex, String> {
    if pattern.is_empty() {
        return Err("the pattern is empty".to_string());
    }
    if pattern.len() > MAX_PATTERN_LEN {
        return Err(format!(
            "the pattern is longer than {MAX_PATTERN_LEN} bytes"
        ));
    }
    RegexBuilder::new(pattern)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_DFA_SIZE_LIMIT)
        .build()
        .map_err(|e| format!("the pattern is not a valid regular expression: {e}"))
}

/// Parses `$.a.b`, `$.items[*].sku`, `**.iban`, `$` or `header:x-card`.
fn parse_field(field: &str) -> Result<Target, String> {
    let field = field.trim();
    if field.is_empty() {
        return Err("field is empty".to_string());
    }
    if field.len() > MAX_FIELD_LEN {
        return Err(format!("field is longer than {MAX_FIELD_LEN} bytes"));
    }
    if field.chars().any(char::is_control) {
        return Err("field has a control character".to_string());
    }
    if let Some(name) = field.strip_prefix("header:") {
        let name = name.trim();
        if name.is_empty() {
            return Err("field 'header:' needs a header name".to_string());
        }
        return Ok(Target::Header(header_key(name)));
    }
    // `$[*].email`: a document that is an array; arrays are passed through.
    let field = match field
        .strip_prefix("$[*]")
        .or_else(|| field.strip_prefix("$[]"))
    {
        Some(rest) => format!("${rest}"),
        None => field.to_string(),
    };
    let rest = if field == "$" {
        ""
    } else if let Some(rest) = field.strip_prefix("$.").filter(|r| !r.is_empty()) {
        rest
    } else if field.starts_with("**") {
        field.as_str()
    } else {
        return Err(format!(
            "field '{field}' must start with '$.', '**' or 'header:'"
        ));
    };
    let mut segments = Vec::new();
    if !rest.is_empty() {
        for raw in rest.split('.') {
            let seg = raw
                .strip_suffix("[*]")
                .or_else(|| raw.strip_suffix("[]"))
                .unwrap_or(raw);
            if seg.is_empty() {
                return Err(format!("field '{field}' has an empty segment"));
            }
            if seg.contains('[') || seg.contains(']') {
                return Err(format!(
                    "field '{field}': array indexes are not supported (arrays are passed \
                     through: '$.items.sku' is the sku of every item)"
                ));
            }
            let segment = match seg {
                "**" => Segment::AnyDepth,
                "*" => Segment::Any,
                s if s.contains('*') => {
                    return Err(format!(
                        "field '{field}': '*' and '**' must be whole segments"
                    ))
                }
                s => Segment::Key(s.to_string()),
            };
            // `**.**` is the same as `**`.
            if segment == Segment::AnyDepth && segments.last() == Some(&Segment::AnyDepth) {
                continue;
            }
            segments.push(segment);
        }
    }
    if segments.len() > MAX_PATH_SEGMENTS {
        return Err(format!(
            "field '{field}' has more than {MAX_PATH_SEGMENTS} segments"
        ));
    }
    Ok(Target::Path(segments))
}

/// Whether `segments` matches the whole key path `keys` (dynamic
/// programming, so `**` never backtracks).
fn path_matches(segments: &[Segment], keys: &[String]) -> bool {
    // Cheap reject: a last key segment must equal the last key.
    if let Some(Segment::Key(last)) = segments.last() {
        if keys.last() != Some(last) {
            return false;
        }
    }
    let n = keys.len();
    let mut cur = vec![false; n + 1];
    cur[0] = true;
    for segment in segments {
        let mut next = vec![false; n + 1];
        match segment {
            Segment::AnyDepth => {
                let mut any = false;
                for (slot, matched) in next.iter_mut().zip(&cur) {
                    any |= *matched;
                    *slot = any;
                }
            }
            Segment::Any => next[1..].copy_from_slice(&cur[..n]),
            Segment::Key(key) => {
                for ((slot, matched), k) in next[1..].iter_mut().zip(&cur).zip(keys) {
                    *slot = *matched && k == key;
                }
            }
        }
        cur = next;
    }
    cur[n]
}

/// Characters that take no space and carry no meaning of their own:
/// zero-width spaces and joiners, direction marks and overrides, the word
/// joiner and invisible operators, the byte order mark and the soft
/// hyphen. Masking ignores them when it matches header names and when it
/// looks for card numbers and addresses.
pub(crate) fn is_invisible(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{2066}'..='\u{2069}'
            | '\u{FEFF}'
    )
}

/// A header name as the rules match it: invisible characters dropped,
/// surrounding whitespace trimmed, lowercase (`" X-Card\u{200B}"` is
/// `x-card`).
pub(crate) fn header_key(name: &str) -> String {
    let visible: String = name.chars().filter(|c| !is_invisible(*c)).collect();
    visible.trim().to_lowercase()
}

/// `*` glob over lowercase text.
fn glob_matches(glob: &str, text: &str) -> bool {
    let parts: Vec<&str> = glob.split('*').collect();
    if parts.len() == 1 {
        return glob == text;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !text.starts_with(first) || text.len() < first.len() + last.len() {
        return false;
    }
    let mut rest = &text[first.len()..];
    for part in &parts[1..parts.len() - 1] {
        match rest.find(part) {
            Some(at) => rest = &rest[at + part.len()..],
            None => return false,
        }
    }
    rest.ends_with(last)
}

/// Replaces every letter and digit with `*` except the last `keep`
/// ones, but never more than half of them, so a short value (a PIN, a
/// CVV) is not shown whole; other characters (separators, `@`, spaces)
/// stay.
fn mask_chars(text: &str, keep: usize) -> String {
    let total = text.chars().filter(|c| c.is_alphanumeric()).count();
    let keep = keep.min(total / 2);
    let mut seen = 0;
    text.chars()
        .map(|c| {
            if c.is_alphanumeric() {
                seen += 1;
                if seen + keep > total {
                    c
                } else {
                    '*'
                }
            } else {
                c
            }
        })
        .collect()
}

/// Whether `text` can be the domain of an e-mail address: letters,
/// digits, `-` and `.` only. Anything else after the `@` (`kim@corp.com
/// pw=hunter2`) could be data, so it is masked instead of shown.
fn looks_like_domain(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 253
        && text.contains(|c: char| c.is_alphanumeric())
        && text
            .chars()
            .all(|c| c.is_alphanumeric() || c == '-' || c == '.')
}

/// What `action` makes of one text value or pattern match.
pub(super) fn apply_text(action: &MaskAction, text: &str) -> String {
    match action {
        MaskAction::Remove => String::new(),
        MaskAction::Replace(with) => with.clone(),
        MaskAction::Mask => mask_chars(text, 0),
        MaskAction::KeepLast(n) => mask_chars(text, *n as usize),
        MaskAction::EmailDomainOnly => match text.rfind('@') {
            Some(at) if looks_like_domain(&text[at + 1..]) => {
                format!("***@{}", &text[at + 1..])
            }
            _ => mask_chars(text, 0),
        },
        MaskAction::Keep => text.to_string(),
    }
}

/// What `action` makes of a whole JSON value (a field rule without a
/// pattern). `remove` is handled by the caller, which drops the field;
/// at the document root it leaves `null`. Strings and numbers change;
/// objects and arrays keep their shape and have their strings and numbers
/// changed; `keep` leaves everything.
pub(super) fn apply_value(action: &MaskAction, value: &mut Value) {
    match action {
        MaskAction::Keep => {}
        MaskAction::Remove => *value = Value::Null,
        MaskAction::Replace(with) => *value = Value::String(with.clone()),
        MaskAction::Mask | MaskAction::KeepLast(_) | MaskAction::EmailDomainOnly => {
            apply_leaves(action, value)
        }
    }
}

fn apply_leaves(action: &MaskAction, value: &mut Value) {
    match value {
        Value::String(s) => *s = apply_text(action, s),
        Value::Number(n) => *value = Value::String(apply_text(action, &n.to_string())),
        Value::Array(items) => items.iter_mut().for_each(|v| apply_leaves(action, v)),
        Value::Object(map) => map.values_mut().for_each(|v| apply_leaves(action, v)),
        Value::Bool(_) | Value::Null => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(
        id: &str,
        field: Option<&str>,
        pattern: Option<&str>,
        action: MaskAction,
    ) -> MaskRuleSpec {
        MaskRuleSpec {
            id: id.to_string(),
            field: field.map(str::to_string),
            pattern: pattern.map(str::to_string),
            action,
            note: None,
        }
    }

    fn keys(path: &[&str]) -> Vec<String> {
        path.iter().map(|k| k.to_string()).collect()
    }

    #[test]
    fn path_grammar() {
        let segs = |f: &str| match parse_field(f).unwrap() {
            Target::Path(s) => s,
            other => panic!("{f}: {other:?}"),
        };
        assert_eq!(segs("$"), vec![]);
        assert_eq!(
            segs("$.customer.email"),
            vec![
                Segment::Key("customer".into()),
                Segment::Key("email".into())
            ]
        );
        assert_eq!(
            segs("$.items[*].sku"),
            vec![Segment::Key("items".into()), Segment::Key("sku".into())]
        );
        assert_eq!(segs("$[*].email"), vec![Segment::Key("email".into())]);
        assert_eq!(
            segs("**.**.iban"),
            vec![Segment::AnyDepth, Segment::Key("iban".into())]
        );
        assert_eq!(
            segs("$.a.*.b"),
            vec![
                Segment::Key("a".into()),
                Segment::Any,
                Segment::Key("b".into())
            ]
        );
        assert_eq!(
            parse_field("header: X-Card ").unwrap(),
            Target::Header("x-card".into())
        );
        for bad in [
            "",
            "customer.email",
            "$.",
            "$.a..b",
            "$.items[0].sku",
            "$.a*",
            "header:",
            "$.a\nb",
        ] {
            assert!(parse_field(bad).is_err(), "{bad:?} should be refused");
        }
        let long = format!("$.{}", vec!["a"; MAX_PATH_SEGMENTS + 1].join("."));
        assert!(parse_field(&long).is_err());
    }

    #[test]
    fn paths_match_keys_with_wildcards() {
        let m = |f: &str, path: &[&str]| match parse_field(f).unwrap() {
            Target::Path(s) => path_matches(&s, &keys(path)),
            _ => unreachable!(),
        };
        assert!(m("$.customer.email", &["customer", "email"]));
        assert!(!m("$.customer.email", &["email"]));
        assert!(!m("$.customer.email", &["x", "customer", "email"]));
        assert!(m("**.iban", &["iban"]));
        assert!(m("**.iban", &["a", "b", "iban"]));
        assert!(!m("**.iban", &["iban", "x"]));
        assert!(m("$.a.*.c", &["a", "b", "c"]));
        assert!(!m("$.a.*.c", &["a", "c"]));
        assert!(m("$.a.**", &["a"]));
        assert!(m("$.a.**", &["a", "b", "c"]));
        assert!(m("$", &[]));
        assert!(!m("$", &["a"]));
        // Keys are matched exactly.
        assert!(!m("$.Email", &["email"]));
    }

    #[test]
    fn header_names_ignore_case_whitespace_and_invisible_characters() {
        let rules = MaskRules::compile(&[
            spec("a", Some("header: X-Card\u{200B} "), None, MaskAction::Mask),
            spec(
                "b",
                Some("header:x-ref-*"),
                Some("[0-9]+"),
                MaskAction::Mask,
            ),
        ])
        .unwrap();
        for name in [
            "x-card",
            "X-CARD",
            " x-card ",
            "x-card\t",
            "x-\u{200B}card",
            "\u{FEFF}X-Card\u{200D}",
            "x\u{00AD}-card",
            "\u{202E}x-card",
        ] {
            assert_eq!(rules.whole_header_rule(name), Some(0), "{name:?}");
        }
        assert_eq!(rules.whole_header_rule("x-cards"), None);
        assert_eq!(rules.whole_header_rule("x card"), None);
        assert_eq!(
            rules
                .header_pattern_rules(" X-Ref-\u{2060}A ")
                .collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(header_key(" \u{200B}X-Card\u{FEFF} "), "x-card");
    }

    #[test]
    fn header_globs() {
        assert!(glob_matches("x-card", "x-card"));
        assert!(glob_matches("x-*", "x-card"));
        assert!(glob_matches("*-id", "trace-id"));
        assert!(glob_matches("a*b*c", "aXXbYYc"));
        assert!(!glob_matches("a*b*c", "aXXc"));
        assert!(!glob_matches("x-*", "y-card"));
        assert!(glob_matches("*", ""));
    }

    #[test]
    fn rules_are_checked() {
        let ok = MaskRules::compile(&[
            spec("a", Some("$.x"), None, MaskAction::Mask),
            spec("b", None, Some("ORD-[0-9]+"), MaskAction::KeepLast(2)),
            spec("c", Some("header:x-*"), None, MaskAction::Keep),
        ])
        .unwrap();
        assert_eq!(ok.len(), 3);
        assert_eq!(ok.ids().collect::<Vec<_>>(), ["a", "b", "c"]);
        let err = |specs: &[MaskRuleSpec]| MaskRules::compile(specs).unwrap_err();
        assert!(err(&[
            spec("a", Some("$.x"), None, MaskAction::Mask),
            spec("a", Some("$.y"), None, MaskAction::Mask),
        ])
        .contains("used twice"));
        assert!(err(&[spec("a b", Some("$.x"), None, MaskAction::Mask)]).contains("id"));
        assert!(err(&[spec("", Some("$.x"), None, MaskAction::Mask)]).contains("id"));
        assert!(err(&[spec("a", None, None, MaskAction::Mask)]).contains("needs"));
        assert!(err(&[spec("a", None, Some("x"), MaskAction::Keep)]).contains("field"));
        assert!(err(&[spec("a", Some("$.x"), Some("x"), MaskAction::Keep)]).contains("pattern"));
        assert!(
            err(&[spec("a", Some("$.x"), None, MaskAction::KeepLast(0))]).contains("keep_last")
        );
        assert!(
            err(&[spec("a", Some("$.x"), None, MaskAction::KeepLast(65))]).contains("keep_last")
        );
        assert!(err(&[spec(
            "a",
            Some("$.x"),
            None,
            MaskAction::Replace("a\u{7}".into())
        )])
        .contains("control"));
        assert!(err(&[spec(
            "a",
            Some("$.x"),
            None,
            MaskAction::Replace("x".repeat(257))
        )])
        .contains("longer"));
        assert!(err(&[spec("a", None, Some("(unclosed"), MaskAction::Mask)]).contains("regular"));
        assert!(err(&[spec("a", None, Some(""), MaskAction::Mask)]).contains("empty"));
        for everything in ["$", "**", "$.*", "$.**", "**.*", "header:*", "header:**"] {
            assert!(
                err(&[spec("a", Some(everything), None, MaskAction::Keep)])
                    .contains("only wildcards"),
                "{everything}"
            );
        }
        assert!(
            MaskRules::compile(&[spec("a", Some("$.support.**"), None, MaskAction::Keep)]).is_ok()
        );
        let too_many: Vec<MaskRuleSpec> = (0..=MAX_MASK_RULES)
            .map(|i| spec(&format!("r{i}"), Some("$.x"), None, MaskAction::Mask))
            .collect();
        assert!(err(&too_many).contains("at most"));
        let mut noted = spec("a", Some("$.x"), None, MaskAction::Mask);
        noted.note = Some("n".repeat(MAX_NOTE_LEN + 1));
        assert!(err(&[noted]).contains("note"));
    }

    #[test]
    fn regex_size_and_length_are_limited() {
        let long = "a".repeat(MAX_PATTERN_LEN + 1);
        assert!(
            MaskRules::compile(&[spec("a", None, Some(&long), MaskAction::Mask)])
                .unwrap_err()
                .contains("longer")
        );
        // Short to write, huge once compiled: refused by the size limit.
        let huge = r"\w{1000}\w{1000}\w{1000}";
        let err = MaskRules::compile(&[spec("a", None, Some(huge), MaskAction::Mask)]).unwrap_err();
        assert!(err.contains("regular expression"), "{err}");
    }

    #[test]
    fn actions_on_text() {
        assert_eq!(apply_text(&MaskAction::Remove, "abc"), "");
        assert_eq!(apply_text(&MaskAction::Replace("[X]".into()), "abc"), "[X]");
        assert_eq!(apply_text(&MaskAction::Mask, "4111-1111"), "****-****");
        assert_eq!(
            apply_text(&MaskAction::KeepLast(4), "4111-1111-1111-1234"),
            "****-****-****-1234"
        );
        // Never more than half of the letters and digits.
        assert_eq!(apply_text(&MaskAction::KeepLast(9), "ab"), "*b");
        assert_eq!(apply_text(&MaskAction::KeepLast(4), "1234"), "**34");
        assert_eq!(apply_text(&MaskAction::KeepLast(4), "123"), "**3");
        assert_eq!(
            apply_text(&MaskAction::KeepLast(64), &"s".repeat(70)),
            format!("{}{}", "*".repeat(35), "s".repeat(35))
        );
        assert_eq!(
            apply_text(&MaskAction::EmailDomainOnly, "kim@corp.com"),
            "***@corp.com"
        );
        assert_eq!(apply_text(&MaskAction::EmailDomainOnly, "no-at"), "**-**");
        assert_eq!(
            apply_text(&MaskAction::EmailDomainOnly, "x@"),
            "x@".replace('x', "*")
        );
        // Only a domain-shaped tail is kept.
        assert_eq!(
            apply_text(&MaskAction::EmailDomainOnly, "kim@corp.com pw=hunter2"),
            "***@****.*** **=*******"
        );
        assert_eq!(
            apply_text(&MaskAction::EmailDomainOnly, "a@SECRET/TOKEN+x"),
            "*@******/*****+*"
        );
        assert_eq!(
            apply_text(&MaskAction::EmailDomainOnly, "홍길동@회사.kr"),
            "***@회사.kr"
        );
        assert_eq!(apply_text(&MaskAction::Keep, "abc"), "abc");
        assert_eq!(apply_text(&MaskAction::Mask, "김민준"), "***");
    }

    #[test]
    fn masking_rules_win_over_keep_and_can_be_dropped() {
        let rules = MaskRules::compile(&[
            spec("ok", Some("$.support"), None, MaskAction::Keep),
            spec("hide", Some("$.support"), None, MaskAction::Mask),
            spec("hk", Some("header:x-a"), None, MaskAction::Keep),
            spec("hm", Some("header:x-*"), None, MaskAction::Mask),
            spec("p", None, Some("x"), MaskAction::Mask),
        ])
        .unwrap();
        let path = keys(&["support"]);
        assert_eq!(rules.whole_value_rule(&path), Some(1));
        assert_eq!(rules.keep_rule(&path), Some(0));
        assert_eq!(rules.whole_header_rule("X-A"), Some(3));
        assert!(rules.has_keep());
        let strict = rules.without_keep();
        assert!(!strict.has_keep());
        assert_eq!(strict.ids().collect::<Vec<_>>(), ["hide", "hm", "p"]);
    }

    #[test]
    fn empty_matches_are_left_alone() {
        let rules =
            MaskRules::compile(&[spec("a", None, Some("x*"), MaskAction::Replace("#".into()))])
                .unwrap();
        let mut seen = Vec::new();
        let out = rules.replace_matches(0, "axxb", |m| seen.push(m.to_string()));
        assert_eq!(out.as_deref(), Some("a#b"));
        assert_eq!(seen, ["xx"]);
        assert_eq!(rules.replace_matches(0, "ab", |_| {}), None);
    }
}
