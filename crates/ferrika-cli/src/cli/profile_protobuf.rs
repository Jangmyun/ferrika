//! `ferrika profile protobuf`: the `protobuf` section of a cluster profile,
//! for decoding Protobuf records without a Schema Registry (local `.proto`
//! files and descriptor sets, and which topics use which message type).

use clap::Args;
use colored::Colorize;
use serde_json::json;

use crate::codec::proto_local::{ProtoTopicRule, ProtobufDecoding, WireHeader};
use crate::kafka::profile::ProfileStore;

/// Command line arguments of `profile protobuf`.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ProfileProtobufArgs {
    /// Profile name
    pub name: String,

    /// Add a .proto file to take message types from (repeatable; stored as
    /// an absolute path)
    #[arg(long = "proto-file", value_name = "PATH")]
    pub proto_file: Vec<String>,

    /// Add a directory .proto imports are relative to, like protoc -I
    /// (repeatable)
    #[arg(long = "proto-include", value_name = "DIR")]
    pub proto_include: Vec<String>,

    /// Add a compiled descriptor set (protoc --include_imports
    /// --descriptor_set_out=FILE) to take message types from (repeatable)
    #[arg(long = "proto-descriptor", value_name = "PATH")]
    pub proto_descriptor: Vec<String>,

    /// The topics the type options apply to: a name, a glob (orders.*) or a
    /// regular expression between slashes (/orders-v[0-9]+/). Replaces the
    /// rule with the same pattern
    #[arg(long, value_name = "PATTERN")]
    pub topic: Option<String>,

    /// Message type of the values of --topic (e.g. shop.v1.Order)
    #[arg(long = "value-proto-type", value_name = "TYPE", requires = "topic")]
    pub value_proto_type: Option<String>,

    /// Message type of the keys of --topic
    #[arg(long = "key-proto-type", value_name = "TYPE", requires = "topic")]
    pub key_proto_type: Option<String>,

    /// Bytes to drop from the front of each key and value of --topic
    #[arg(long = "proto-skip-bytes", value_name = "N", requires = "topic")]
    pub proto_skip_bytes: Option<usize>,

    /// Confluent wire-format header of --topic: auto (default), confluent or none
    #[arg(long = "proto-wire-header", value_name = "MODE", requires = "topic")]
    pub proto_wire_header: Option<WireHeader>,

    /// Remove the rule with this topic pattern (repeatable)
    #[arg(long = "remove-topic", value_name = "PATTERN")]
    pub remove_topic: Vec<String>,

    /// Remove the whole Protobuf section
    #[arg(
        long,
        conflicts_with_all = [
            "proto_file", "proto_include", "proto_descriptor", "topic", "remove_topic"
        ]
    )]
    pub clear: bool,
}

impl ProfileProtobufArgs {
    fn changes_something(&self) -> bool {
        self.clear
            || !self.proto_file.is_empty()
            || !self.proto_include.is_empty()
            || !self.proto_descriptor.is_empty()
            || self.topic.is_some()
            || !self.remove_topic.is_empty()
    }

    /// `current` with these options applied; paths become absolute and must
    /// exist. `None` when nothing is left.
    fn apply(
        &self,
        current: Option<&ProtobufDecoding>,
    ) -> anyhow::Result<Option<ProtobufDecoding>> {
        if self.clear {
            return Ok(None);
        }
        let mut decoding = current.cloned().unwrap_or_default();
        add_paths(&mut decoding.proto_files, &self.proto_file, false)?;
        add_paths(&mut decoding.include_paths, &self.proto_include, true)?;
        add_paths(&mut decoding.descriptor_sets, &self.proto_descriptor, false)?;
        for pattern in &self.remove_topic {
            let before = decoding.topics.len();
            decoding.topics.retain(|r| r.topic != *pattern);
            if decoding.topics.len() == before {
                anyhow::bail!(
                    "Profile '{}' has no Protobuf rule for topic {pattern}",
                    self.name
                );
            }
        }
        if let Some(topic) = &self.topic {
            if self.value_proto_type.is_none() && self.key_proto_type.is_none() {
                anyhow::bail!("--topic needs --value-proto-type or --key-proto-type");
            }
            let rule = ProtoTopicRule {
                topic: topic.clone(),
                key_type: self.key_proto_type.clone(),
                value_type: self.value_proto_type.clone(),
                skip_bytes: self.proto_skip_bytes.unwrap_or(0),
                wire_header: self.proto_wire_header.unwrap_or_default(),
            };
            match decoding.topics.iter_mut().find(|r| r.topic == *topic) {
                Some(existing) => *existing = rule,
                None => decoding.topics.push(rule),
            }
        }
        Ok((!decoding.is_empty()).then_some(decoding))
    }
}

/// Adds `paths` (made absolute; they must exist) to `list` unless present.
fn add_paths(list: &mut Vec<String>, paths: &[String], dir: bool) -> anyhow::Result<()> {
    for path in paths {
        let absolute = std::path::absolute(path).map_err(|e| anyhow::anyhow!("{path}: {e}"))?;
        let ok = if dir {
            absolute.is_dir()
        } else {
            absolute.is_file()
        };
        if !ok {
            anyhow::bail!(
                "{} is not {}",
                absolute.display(),
                if dir { "a directory" } else { "a file" }
            );
        }
        let text = absolute.to_string_lossy().into_owned();
        if !list.contains(&text) {
            list.push(text);
        }
    }
    Ok(())
}

/// Runs `profile protobuf`: shows the section, or changes it after checking
/// that its files load and its message types exist.
pub fn handle(
    store: &mut ProfileStore,
    args: &ProfileProtobufArgs,
    json: bool,
) -> anyhow::Result<()> {
    let profile = store
        .profiles
        .get(&args.name)
        .ok_or_else(|| anyhow::anyhow!("Profile '{}' not found", args.name))?;
    if !args.changes_something() {
        print(&args.name, profile.protobuf.as_ref(), json, "unchanged")?;
        return Ok(());
    }
    let updated = args.apply(profile.protobuf.as_ref())?;
    if let Some(decoding) = &updated {
        if !decoding.topics.is_empty()
            || !decoding.proto_files.is_empty()
            || !decoding.descriptor_sets.is_empty()
        {
            crate::kafka::schema::load_local_protobuf(decoding)?;
        }
    }
    if let Some(profile) = store.profiles.get_mut(&args.name) {
        profile.protobuf = updated.clone();
    }
    store.save()?;
    print(&args.name, updated.as_ref(), json, "updated")
}

fn print(
    name: &str,
    decoding: Option<&ProtobufDecoding>,
    json: bool,
    result: &str,
) -> anyhow::Result<()> {
    if json {
        crate::cli::output::print_json(&json!({
            "profile": name,
            "result": result,
            "protobuf": decoding,
        }))?;
        return Ok(());
    }
    let Some(decoding) = decoding else {
        println!(
            "{} Profile '{}' decodes Protobuf only through a Schema Registry.",
            "✔".green().bold(),
            name.cyan()
        );
        return Ok(());
    };
    println!(
        "{} Profile '{}' decodes Protobuf with local types (consume -D, MCP peek_messages):",
        "✔".green().bold(),
        name.cyan()
    );
    for (label, list) in [
        (".proto file", &decoding.proto_files),
        ("include path", &decoding.include_paths),
        ("descriptor set", &decoding.descriptor_sets),
    ] {
        for item in list {
            println!("  {label}: {item}");
        }
    }
    for rule in &decoding.topics {
        println!("  topic {}: {}", rule.topic.cyan(), rule_text(rule));
    }
    Ok(())
}

/// `value shop.v1.Order, key shop.v1.Key, skip 2 bytes, header confluent`.
pub fn rule_text(rule: &ProtoTopicRule) -> String {
    let mut parts = Vec::new();
    if let Some(t) = &rule.value_type {
        parts.push(format!("value {t}"));
    }
    if let Some(t) = &rule.key_type {
        parts.push(format!("key {t}"));
    }
    if rule.skip_bytes > 0 {
        parts.push(format!("skip {} byte(s)", rule.skip_bytes));
    }
    if rule.wire_header != WireHeader::Auto {
        parts.push(format!("wire header {}", rule.wire_header));
    }
    parts.join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser, Debug)]
    struct Cli {
        #[command(flatten)]
        args: ProfileProtobufArgs,
    }

    fn parse(argv: &[&str]) -> Result<ProfileProtobufArgs, clap::Error> {
        let mut all = vec!["protobuf", "dev"];
        all.extend_from_slice(argv);
        Cli::try_parse_from(all).map(|c| c.args)
    }

    #[test]
    fn rules_are_added_replaced_and_removed() {
        let dir =
            std::env::temp_dir().join(format!("ferrika-proto-profile-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("order.proto");
        std::fs::write(&file, "package shop; message Order {}").unwrap();
        let file_text = file.to_string_lossy().into_owned();
        let dir_text = dir.to_string_lossy().into_owned();

        let args = parse(&[
            "--proto-file",
            &file_text,
            "--proto-include",
            &dir_text,
            "--topic",
            "orders.*",
            "--value-proto-type",
            "shop.Order",
        ])
        .unwrap();
        assert!(args.changes_something());
        let decoding = args.apply(None).unwrap().unwrap();
        assert_eq!(
            decoding.proto_files,
            [std::path::absolute(&file).unwrap().to_string_lossy()]
        );
        assert_eq!(decoding.topics.len(), 1);
        assert_eq!(rule_text(&decoding.topics[0]), "value shop.Order");

        // Same file again: not added twice; same pattern: replaced.
        let again = parse(&[
            "--proto-file",
            &file_text,
            "--topic",
            "orders.*",
            "--key-proto-type",
            "shop.Order",
            "--proto-skip-bytes",
            "1",
            "--proto-wire-header",
            "none",
        ])
        .unwrap();
        let decoding = again.apply(Some(&decoding)).unwrap().unwrap();
        assert_eq!(decoding.proto_files.len(), 1);
        assert_eq!(decoding.topics.len(), 1);
        assert_eq!(
            rule_text(&decoding.topics[0]),
            "key shop.Order, skip 1 byte(s), wire header none"
        );

        let remove = parse(&["--remove-topic", "orders.*"]).unwrap();
        let left = remove.apply(Some(&decoding)).unwrap().unwrap();
        assert!(left.topics.is_empty());
        assert!(parse(&["--remove-topic", "nope"])
            .unwrap()
            .apply(Some(&left))
            .is_err());
        assert_eq!(
            parse(&["--clear"]).unwrap().apply(Some(&left)).unwrap(),
            None
        );

        // A missing file, a type without --topic, --topic without a type.
        assert!(parse(&["--proto-file", "no/such.proto"])
            .unwrap()
            .apply(None)
            .is_err());
        assert!(parse(&["--value-proto-type", "X"]).is_err());
        assert!(parse(&["--topic", "t"]).unwrap().apply(None).is_err());
        assert!(parse(&["--clear", "--topic", "t"]).is_err());
        assert!(!parse(&[]).unwrap().changes_something());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
