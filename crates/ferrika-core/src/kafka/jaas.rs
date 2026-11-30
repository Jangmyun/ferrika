//! Reading `sasl.jaas.config` values: the login module class and its
//! `key=value` options.
//!
//! A JAAS line looks like
//! `org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="s3cret";`.
//! The reading follows the Kafka Java client (`JaasConfig`, a
//! `java.io.StreamTokenizer`): `//` and `/* */` comments are skipped,
//! values may be double- or single-quoted with backslash escapes (`\"`,
//! `\\`, `\n`, `\t`, octal), and when an option repeats the last one counts.
//! It is more lenient than Java where Java would refuse the line: bare
//! values may hold any character but whitespace, `=`, `;` and braces, and
//! the closing `;` may be missing. A pasted JAAS file entry
//! (`KafkaClient { ... };`) is accepted too (the `KafkaClient` section when
//! there are several). Only the first login module is read; Kafka clients
//! accept exactly one ([`module_count`] tells).

use std::collections::BTreeMap;

/// The login module class of the first entry
/// (`org.apache.kafka.common.security.scram.ScramLoginModule`).
pub fn login_module(jaas: &str) -> Option<String> {
    entries(jaas).into_iter().next()?.module
}

/// The options of the first login module, by their exact names.
pub fn options(jaas: &str) -> BTreeMap<String, String> {
    entries(jaas)
        .into_iter()
        .next()
        .map(|e| e.options)
        .unwrap_or_default()
}

/// How many login modules the text holds (Kafka clients take one).
pub fn module_count(jaas: &str) -> usize {
    entries(jaas).len()
}

/// One option of the first login module (`username`, `password`,
/// `clientId`, ...). The whole name must match: `password` does not find
/// `truststorepassword`.
pub fn value(jaas: &str, key: &str) -> Option<String> {
    options(jaas).remove(key)
}

/// `extension_<name>="value"` options of an OAuthBearerLoginModule entry,
/// keyed by `<name>`.
pub fn extensions(jaas: &str) -> BTreeMap<String, String> {
    options(jaas)
        .into_iter()
        .filter_map(|(key, value)| {
            let name = key.strip_prefix("extension_")?;
            (!name.is_empty() && name.bytes().all(|b| b.is_ascii_alphabetic()))
                .then(|| (name.to_string(), value))
        })
        .collect()
}

/// One login module: its class (absent when the text starts with an
/// option) and its options.
struct Entry {
    module: Option<String>,
    options: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Eq)]
enum Token {
    /// A bare word: a class name, a control flag, an option name or value.
    Word(String),
    /// A quoted value, escapes resolved.
    Quoted(String),
    /// `=`, `;`, `{` or `}`.
    Punct(char),
}

impl Token {
    fn text(&self) -> Option<&str> {
        match self {
            Token::Word(t) | Token::Quoted(t) => Some(t),
            Token::Punct(_) => None,
        }
    }
}

fn entries(jaas: &str) -> Vec<Entry> {
    let tokens = tokenize(jaas);
    let body = section(&tokens);
    let mut out = Vec::new();
    let mut i = 0;
    while i < body.len() {
        if body[i] == Token::Punct(';') {
            i += 1;
            continue;
        }
        let mut entry = Entry {
            module: None,
            options: BTreeMap::new(),
        };
        // The class and the control flag: words not followed by '='.
        let mut words = 0;
        while let Some(Token::Word(word)) = body.get(i) {
            if body.get(i + 1) == Some(&Token::Punct('=')) {
                break;
            }
            if words == 0 {
                entry.module = Some(word.clone());
            }
            words += 1;
            i += 1;
        }
        // `key = value` pairs up to ';'; a repeated key keeps the last value.
        while i < body.len() && body[i] != Token::Punct(';') {
            let key = body[i].text();
            let value = body.get(i + 2).and_then(Token::text);
            match (key, body.get(i + 1), value) {
                (Some(key), Some(Token::Punct('=')), Some(value)) => {
                    entry.options.insert(key.to_string(), value.to_string());
                    i += 3;
                }
                _ => i += 1,
            }
        }
        if entry.module.is_some() || !entry.options.is_empty() {
            out.push(entry);
        }
    }
    out
}

/// The tokens inside `Name { ... }` of a JAAS file (the `KafkaClient`
/// section, else the first), or all of them.
fn section(tokens: &[Token]) -> &[Token] {
    let mut sections = Vec::new();
    let mut i = 0;
    while i + 1 < tokens.len() {
        let (Token::Word(name), Token::Punct('{')) = (&tokens[i], &tokens[i + 1]) else {
            break;
        };
        let start = i + 2;
        let end = tokens[start..]
            .iter()
            .position(|t| *t == Token::Punct('}'))
            .map_or(tokens.len(), |p| start + p);
        sections.push((name.as_str(), &tokens[start..end]));
        i = end + 1;
        while tokens.get(i) == Some(&Token::Punct(';')) {
            i += 1;
        }
    }
    sections
        .iter()
        .find(|(name, _)| *name == "KafkaClient")
        .or_else(|| sections.first())
        .map_or(tokens, |(_, body)| body)
}

fn tokenize(text: &str) -> Vec<Token> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            c if c.is_whitespace() => i += 1,
            '/' if chars.get(i + 1) == Some(&'/') => {
                while i < chars.len() && chars[i] != '\n' && chars[i] != '\r' {
                    i += 1;
                }
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                i += 2;
                while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
                    i += 1;
                }
                i += 2;
            }
            '=' | ';' | '{' | '}' => {
                out.push(Token::Punct(c));
                i += 1;
            }
            '"' | '\'' => {
                let (value, next) = quoted(&chars, i + 1, c);
                out.push(Token::Quoted(value));
                i = next;
            }
            _ => {
                let start = i;
                while i < chars.len()
                    && !chars[i].is_whitespace()
                    && !matches!(chars[i], '=' | ';' | '{' | '}')
                {
                    i += 1;
                }
                out.push(Token::Word(chars[start..i].iter().collect()));
            }
        }
    }
    out
}

/// A quoted string starting after its opening `quote`, with Java's
/// escapes; it ends at the closing quote or, unterminated, at the end of
/// the line. Returns the value and the index after it.
fn quoted(chars: &[char], mut i: usize, quote: char) -> (String, usize) {
    let mut value = String::new();
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        match c {
            c if c == quote => return (value, i),
            '\n' | '\r' => return (value, i),
            '\\' => {
                let Some(&next) = chars.get(i) else { break };
                i += 1;
                match next {
                    '0'..='7' => {
                        // Up to three octal digits (two when the first is 4-7).
                        let max = if next <= '3' { 3 } else { 2 };
                        let mut code = next.to_digit(8).unwrap_or_default();
                        let mut digits = 1;
                        while digits < max {
                            let Some(d) = chars.get(i).and_then(|d| d.to_digit(8)) else {
                                break;
                            };
                            code = code * 8 + d;
                            i += 1;
                            digits += 1;
                        }
                        value.extend(char::from_u32(code));
                    }
                    'a' => value.push('\u{7}'),
                    'b' => value.push('\u{8}'),
                    'f' => value.push('\u{c}'),
                    'n' => value.push('\n'),
                    'r' => value.push('\r'),
                    't' => value.push('\t'),
                    'v' => value.push('\u{b}'),
                    other => value.push(other),
                }
            }
            c => value.push(c),
        }
    }
    (value, i)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: &str = "org.apache.kafka.common.security.plain.PlainLoginModule required \
                         username=\"app\" password=\"s3cret\";";

    #[test]
    fn reads_quoted_values_and_the_module() {
        assert_eq!(value(PLAIN, "username").as_deref(), Some("app"));
        assert_eq!(value(PLAIN, "password").as_deref(), Some("s3cret"));
        assert_eq!(
            login_module(PLAIN).as_deref(),
            Some("org.apache.kafka.common.security.plain.PlainLoginModule")
        );
        assert!(!options(PLAIN).contains_key("required"));
    }

    #[test]
    fn escaped_quotes_stay_in_the_value() {
        let jaas = r#"x.ScramLoginModule required username="app" password="pa\"ss\\word";"#;
        assert_eq!(value(jaas, "password").as_deref(), Some(r#"pa"ss\word"#));
    }

    #[test]
    fn unquoted_and_single_quoted_values() {
        let jaas = "x.PlainLoginModule required username=app password='p w';";
        assert_eq!(value(jaas, "username").as_deref(), Some("app"));
        assert_eq!(value(jaas, "password").as_deref(), Some("p w"));
        // Spaces around '=' and no trailing ';'.
        let jaas = "x.PlainLoginModule required username = \"a\"\n  password=b";
        assert_eq!(value(jaas, "username").as_deref(), Some("a"));
        assert_eq!(value(jaas, "password").as_deref(), Some("b"));
    }

    #[test]
    fn whole_key_names_only() {
        let jaas = "x.PlainLoginModule required truststorepassword=\"wrong\" \
                    myusername=\"nope\" username=\"app\";";
        assert_eq!(value(jaas, "password"), None);
        assert_eq!(value(jaas, "username").as_deref(), Some("app"));
        let jaas = "x.PlainLoginModule required truststorepassword=\"wrong\" password=\"right\";";
        assert_eq!(value(jaas, "password").as_deref(), Some("right"));
    }

    #[test]
    fn values_with_semicolons_and_equals_inside_quotes() {
        let jaas = r#"x.OAuthBearerLoginModule required clientId="id" clientSecret="a;b=c" scope="s1 s2" extension_logicalCluster="lkc-1" extension_x1="bad";"#;
        assert_eq!(value(jaas, "clientSecret").as_deref(), Some("a;b=c"));
        assert_eq!(value(jaas, "scope").as_deref(), Some("s1 s2"));
        let ext = extensions(jaas);
        assert_eq!(ext.get("logicalCluster").map(String::as_str), Some("lkc-1"));
        // Names with digits are not taken (librdkafka refuses them).
        assert_eq!(ext.len(), 1);
    }

    #[test]
    fn only_the_first_entry_is_read() {
        let jaas = "a.PlainLoginModule required username=\"one\"; b.PlainLoginModule required username=\"two\";";
        assert_eq!(value(jaas, "username").as_deref(), Some("one"));
    }

    #[test]
    fn jaas_file_entries() {
        let file = "KafkaClient {\n  org.apache.kafka.common.security.scram.ScramLoginModule required\n  username=\"app\"\n  password=\"pw\";\n};\n";
        assert_eq!(
            login_module(file).as_deref(),
            Some("org.apache.kafka.common.security.scram.ScramLoginModule")
        );
        assert_eq!(value(file, "password").as_deref(), Some("pw"));
    }

    #[test]
    fn msk_iam_and_kerberos_options() {
        let msk = "software.amazon.msk.auth.iam.IAMLoginModule required awsProfileName=\"prod\";";
        assert_eq!(value(msk, "awsProfileName").as_deref(), Some("prod"));
        let krb = "com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true \
                   keyTab=\"/etc/app.keytab\" principal=\"app@EXAMPLE.COM\";";
        assert_eq!(value(krb, "useKeyTab").as_deref(), Some("true"));
        assert_eq!(value(krb, "principal").as_deref(), Some("app@EXAMPLE.COM"));
    }

    #[test]
    fn empty_and_broken_input() {
        assert!(options("").is_empty());
        assert_eq!(login_module(""), None);
        // An unterminated quote takes the rest of the line.
        assert_eq!(
            value("x required password=\"abc", "password").as_deref(),
            Some("abc")
        );
        assert_eq!(
            value("x required password=\"abc\n username=u;", "username").as_deref(),
            Some("u")
        );
        assert_eq!(module_count(""), 0);
        assert_eq!(module_count("// only a comment"), 0);
    }

    #[test]
    fn comments_are_skipped() {
        let file = "KafkaClient {\n  // old: username=\"old\" password=\"old-pw\"\n  \
                    org.apache.kafka.common.security.plain.PlainLoginModule required\n  \
                    /* username=\"also-old\" */ username=\"app\"\n  password=\"pw\"; // done\n};\n";
        assert_eq!(
            login_module(file).as_deref(),
            Some("org.apache.kafka.common.security.plain.PlainLoginModule")
        );
        assert_eq!(value(file, "username").as_deref(), Some("app"));
        assert_eq!(value(file, "password").as_deref(), Some("pw"));
        // Comment markers inside quotes are part of the value.
        let jaas = r#"x.PlainLoginModule required username="a//b" password="c/*d*/";"#;
        assert_eq!(value(jaas, "username").as_deref(), Some("a//b"));
        assert_eq!(value(jaas, "password").as_deref(), Some("c/*d*/"));
    }

    #[test]
    fn braces_and_semicolons_inside_quotes_in_a_jaas_file() {
        let file = "KafkaClient {\n  x.ScramLoginModule required username=\"app\" \
                    password=\"p}w{;x\";\n};";
        assert_eq!(value(file, "password").as_deref(), Some("p}w{;x"));
        assert_eq!(value(file, "username").as_deref(), Some("app"));
    }

    #[test]
    fn the_kafka_client_section_is_preferred() {
        let file = "KafkaServer {\n  x.PlainLoginModule required username=\"broker\";\n};\n\
                    KafkaClient {\n  y.ScramLoginModule required username=\"client\";\n};\n";
        assert_eq!(value(file, "username").as_deref(), Some("client"));
        assert_eq!(login_module(file).as_deref(), Some("y.ScramLoginModule"));
    }

    #[test]
    fn java_escapes_and_repeated_keys() {
        // As java.io.StreamTokenizer reads them.
        let jaas = r#"x.PlainLoginModule required password="a\tb\nc\101\q";"#;
        assert_eq!(value(jaas, "password").as_deref(), Some("a\tb\ncAq"));
        // Kafka puts the options into a map: the last one counts.
        let jaas = r#"x.PlainLoginModule required username="one" username="two";"#;
        assert_eq!(value(jaas, "username").as_deref(), Some("two"));
    }

    #[test]
    fn several_modules_are_counted() {
        let one = "a.PlainLoginModule required username=\"one\";";
        assert_eq!(module_count(one), 1);
        let two = "a.PlainLoginModule required username=\"one\"; b.PlainLoginModule optional;";
        assert_eq!(module_count(two), 2);
        assert_eq!(value(two, "username").as_deref(), Some("one"));
        // Options without a class still count as an entry.
        assert_eq!(module_count("username=\"u\" password=\"p\""), 1);
        assert_eq!(login_module("username=\"u\" password=\"p\""), None);
    }
}
