//! Reading `sasl.jaas.config` values: the login module class and its
//! `key=value` options.
//!
//! A JAAS line looks like
//! `org.apache.kafka.common.security.plain.PlainLoginModule required username="app" password="s3cret";`.
//! Values may be double-quoted (with `\"` and `\\` escapes), single-quoted
//! or bare. A pasted JAAS file entry (`KafkaClient { ... };`) is accepted
//! too; only the first login module is read.

use std::collections::BTreeMap;

/// The login module class of the first entry
/// (`org.apache.kafka.common.security.scram.ScramLoginModule`).
pub fn login_module(jaas: &str) -> Option<String> {
    let body = entry_body(jaas);
    let class: String = body
        .trim_start()
        .chars()
        .take_while(|c| !c.is_whitespace() && *c != ';')
        .collect();
    (!class.is_empty() && !class.contains('=')).then_some(class)
}

/// The options of the first login module, by their exact names.
pub fn options(jaas: &str) -> BTreeMap<String, String> {
    let body = entry_body(jaas);
    let mut out = BTreeMap::new();
    let mut chars = body.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let Some(&c) = chars.peek() else { break };
        if c == ';' {
            break;
        }
        // A word: an option name, the class or the flag.
        let mut word = String::new();
        while let Some(&c) = chars.peek() {
            if c.is_whitespace() || c == '=' || c == ';' {
                break;
            }
            word.push(c);
            chars.next();
        }
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        if chars.peek() != Some(&'=') {
            // The class name, the control flag (`required`) or a stray word.
            if word.is_empty() {
                chars.next();
            }
            continue;
        }
        chars.next(); // '='
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let value = match chars.peek() {
            Some(&q) if q == '"' || q == '\'' => {
                chars.next();
                let mut value = String::new();
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => {
                            if let Some(next) = chars.next() {
                                value.push(next);
                            }
                        }
                        c if c == q => break,
                        c => value.push(c),
                    }
                }
                value
            }
            _ => {
                let mut value = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_whitespace() || c == ';' {
                        break;
                    }
                    value.push(c);
                    chars.next();
                }
                value
            }
        };
        if !word.is_empty() {
            out.entry(word).or_insert(value);
        }
    }
    out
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

/// The text inside `Name { ... }` of a JAAS file entry, or `jaas` itself.
fn entry_body(jaas: &str) -> &str {
    let trimmed = jaas.trim();
    match trimmed.split_once('{') {
        // `KafkaClient {`: a name made of one word before the brace.
        Some((name, rest))
            if !name.trim().is_empty()
                && !name.trim().contains(char::is_whitespace)
                && !name.contains('=') =>
        {
            rest.split_once('}').map_or(rest, |(body, _)| body)
        }
        _ => trimmed,
    }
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
        // An unterminated quote takes the rest of the text.
        assert_eq!(
            value("x required password=\"abc", "password").as_deref(),
            Some("abc")
        );
    }
}
