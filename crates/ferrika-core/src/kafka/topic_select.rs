//! Resolve a fixed set of topics before starting a read.

use std::collections::BTreeSet;

use regex::Regex;

use crate::error::{KafkaError, KafkaResult};
use crate::kafka::internal_topic::is_internal_topic;
use crate::kafka::{
    admin::KafkaAdminClient, config::KafkaClientConfig, consumer::KafkaConsumerClient, wire,
};
use crate::model::cluster::GroupType;

/// Maximum number of topics in one read.
pub const MAX_TOPICS: usize = 50;

/// How to select topics. Group topics must be obtained from both committed
/// offsets and current assignments before calling [`TopicSelector::resolve`].
#[derive(Debug, Clone)]
pub enum TopicSelector {
    Names(Vec<String>),
    Regex(Regex),
    ConsumedBy(String),
}

/// Sorted topic matches and the capped subset usable for one read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMatches {
    /// All unique matched topics in alphabetical order.
    pub all: Vec<String>,
    /// The first at most [`MAX_TOPICS`] matches.
    pub selected: Vec<String>,
    /// Whether `selected` omits any matches.
    pub truncated: bool,
}

impl TopicSelector {
    /// Resolve once from broker metadata, including group offsets and assignments.
    /// Errors obtaining any part of the group state are returned to the caller.
    pub fn resolve_cluster(&self, config: &KafkaClientConfig) -> KafkaResult<Vec<String>> {
        let matches = self.resolve_cluster_inner(config, true)?;
        enforce_cap(matches)
    }

    /// Resolve all matches from the cluster, retaining the capped subset too.
    /// Metadata errors on any matched topic are returned, including beyond the cap.
    pub fn resolve_cluster_all(&self, config: &KafkaClientConfig) -> KafkaResult<TopicMatches> {
        self.resolve_cluster_inner(config, false)
    }

    fn resolve_cluster_inner(
        &self,
        config: &KafkaClientConfig,
        strict: bool,
    ) -> KafkaResult<TopicMatches> {
        let admin = KafkaAdminClient::new(config)?;
        let metadata = admin.fetch_metadata(None, None)?;
        let mut names = Vec::new();
        let mut partitions = Vec::new();
        let mut unreadable = Vec::new();
        for topic in &metadata.topics {
            if let Some(error) = &topic.error {
                // A group's committed offsets are looked up per partition,
                // so a topic without metadata could hide one: fail closed.
                // A regex only fails when it selects such a topic.
                if matches!(self, Self::ConsumedBy(_)) {
                    return Err(KafkaError::admin(format!(
                        "Cannot read metadata for '{}': {error}",
                        topic.name
                    )));
                }
                unreadable.push((topic.name.clone(), error.clone()));
            }
            names.push(topic.name.clone());
            if !is_internal_topic(&topic.name) {
                partitions.extend(topic.partitions.iter().map(|p| (topic.name.as_str(), p.id)));
            }
        }
        let mut group_topics = Vec::new();
        if let Self::ConsumedBy(group) = self {
            let group_config = config.clone().with_group_id(group);
            let consumer = KafkaConsumerClient::new(&group_config)?;
            let offsets = consumer.committed_list_for(&partitions, None)?;
            if offsets.count() != partitions.len() {
                return Err(KafkaError::admin(format!(
                    "Incomplete committed offsets for group '{group}'"
                )));
            }
            for offset in offsets.elements() {
                offset.error().map_err(|e| {
                    KafkaError::admin(format!("Cannot read offsets for group '{group}': {e}"))
                })?;
                if matches!(offset.offset(), rdkafka::Offset::Offset(n) if n >= 0) {
                    group_topics.push(offset.topic().to_string());
                }
            }
            let assignments = match wire::group_type(config, group)? {
                Some(GroupType::Classic) | None => admin.classic_group_assignments(group)?,
                Some(GroupType::Consumer) => {
                    let described =
                        wire::describe_consumer_groups(config, std::slice::from_ref(group))?;
                    let (_, result) = described.into_iter().next().ok_or_else(|| {
                        KafkaError::admin(format!("Cannot describe group '{group}'"))
                    })?;
                    let listing = result.map_err(KafkaError::admin)?;
                    listing
                        .members
                        .into_iter()
                        .flat_map(|m| m.assignment.into_iter().map(|(topic, _)| topic))
                        .collect()
                }
                Some(kind) => {
                    return Err(KafkaError::config(format!(
                        "Unsupported group type {kind} for topic selection"
                    )))
                }
            };
            group_topics.extend(assignments);
        }
        let matches = self.resolve_all(&names, &group_topics)?;
        if strict && matches.truncated {
            return Err(KafkaError::Config(format!(
                "topic selector matched {} topics; the maximum is {MAX_TOPICS}",
                matches.all.len()
            )));
        }
        refuse_unreadable(&matches.all, &unreadable)?;
        Ok(matches)
    }

    /// Resolve against one metadata snapshot and, for a group selector, the
    /// union of its committed and assigned topics. Callers must propagate any
    /// errors fetching that union rather than passing a partial result.
    pub fn resolve(
        &self,
        metadata: &[String],
        group_topics: &[String],
    ) -> KafkaResult<Vec<String>> {
        enforce_cap(self.resolve_all(metadata, group_topics)?)
    }

    /// Resolve all matches against a metadata snapshot and group topic union.
    pub fn resolve_all(
        &self,
        metadata: &[String],
        group_topics: &[String],
    ) -> KafkaResult<TopicMatches> {
        if matches!(self, Self::Names(names) if names.is_empty()) {
            return Err(KafkaError::Config("no topic given".into()));
        }
        if matches!(self, Self::Names(names) if names.iter().any(|name| name.is_empty())) {
            return Err(KafkaError::Config("topic names cannot be empty".into()));
        }
        let topics: BTreeSet<String> = match self {
            Self::Names(names) => names.iter().cloned().collect(),
            Self::Regex(pattern) => metadata
                .iter()
                .filter(|name| !is_internal_topic(name) && pattern.is_match(name))
                .cloned()
                .collect(),
            Self::ConsumedBy(_) => {
                let group: BTreeSet<_> = group_topics.iter().collect();
                metadata
                    .iter()
                    .filter(|name| !is_internal_topic(name) && group.contains(name))
                    .cloned()
                    .collect()
            }
        };
        if topics.is_empty() {
            return Err(KafkaError::Config(
                "topic selector matched no topics".into(),
            ));
        }
        let all: Vec<_> = topics.into_iter().collect();
        let selected = all.iter().take(MAX_TOPICS).cloned().collect();
        let truncated = all.len() > MAX_TOPICS;
        Ok(TopicMatches {
            all,
            selected,
            truncated,
        })
    }
}

fn enforce_cap(matches: TopicMatches) -> KafkaResult<Vec<String>> {
    if matches.truncated {
        return Err(KafkaError::Config(format!(
            "topic selector matched {} topics; the maximum is {MAX_TOPICS}",
            matches.all.len()
        )));
    }
    Ok(matches.selected)
}

/// Fails when a selected topic's metadata could not be read.
fn refuse_unreadable(topics: &[String], unreadable: &[(String, String)]) -> KafkaResult<()> {
    match unreadable.iter().find(|(name, _)| topics.contains(name)) {
        Some((name, error)) => Err(KafkaError::admin(format!(
            "Cannot read metadata for '{name}': {error}"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_matches_are_sorted_deduplicated_and_capped() {
        let mut names: Vec<_> = (0..51).rev().map(|n| format!("topic-{n:02}")).collect();
        names.push(names[0].clone());
        let matches = TopicSelector::Names(names).resolve_all(&[], &[]).unwrap();
        assert_eq!(matches.all.len(), 51);
        assert_eq!(matches.selected, matches.all[..50]);
        assert_eq!(matches.all[0], "topic-00");
        assert!(matches.truncated);
        assert!(enforce_cap(matches).is_err());
    }

    #[test]
    fn regex_and_group_matches_keep_everything_beyond_the_cap() {
        let metadata: Vec<String> = (0..60).map(|n| format!("t-{n:02}")).collect();
        let regex = TopicSelector::Regex(Regex::new("^t-").unwrap());
        let group = TopicSelector::ConsumedBy("g".into());
        for (selector, group_topics) in [(regex, Vec::new()), (group, metadata.clone())] {
            let matches = selector.resolve_all(&metadata, &group_topics).unwrap();
            assert_eq!(matches.all, metadata);
            assert_eq!(matches.selected, metadata[..MAX_TOPICS]);
            assert!(matches.truncated);
            // The strict variant still refuses the same selection.
            assert!(selector
                .resolve(&metadata, &group_topics)
                .unwrap_err()
                .to_string()
                .contains("maximum is 50"));
        }
    }

    #[test]
    fn matches_at_the_cap_are_not_truncated() {
        let metadata: Vec<String> = (0..MAX_TOPICS).rev().map(|n| format!("t-{n:02}")).collect();
        let matches = TopicSelector::Regex(Regex::new(".").unwrap())
            .resolve_all(&metadata, &[])
            .unwrap();
        assert!(!matches.truncated);
        assert_eq!(matches.selected, matches.all);
        assert_eq!(matches.all[0], "t-00");
        assert!(TopicSelector::Regex(Regex::new("^none$").unwrap())
            .resolve_all(&metadata, &[])
            .is_err());
    }

    #[test]
    fn unreadable_metadata_fails_only_for_selected_topics() {
        let unreadable = vec![("broken".to_string(), "LeaderNotAvailable".to_string())];
        assert!(refuse_unreadable(&["orders".into()], &unreadable).is_ok());
        let err = refuse_unreadable(&["orders".into(), "broken".into()], &unreadable).unwrap_err();
        assert!(err.to_string().contains("broken"), "{err}");
    }

    #[test]
    fn an_empty_name_list_says_no_topic_was_given() {
        let err = TopicSelector::Names(vec![]).resolve(&[], &[]).unwrap_err();
        assert!(err.to_string().contains("no topic given"), "{err}");
    }

    #[test]
    fn selectors_exclude_internal_topics_unless_named() {
        let metadata = vec!["orders".into(), "payments".into(), "_internal".into()];
        let regex = TopicSelector::Regex(Regex::new(".*").unwrap());
        assert_eq!(
            regex.resolve(&metadata, &[]).unwrap(),
            ["orders", "payments"]
        );
        let group = TopicSelector::ConsumedBy("g".into());
        assert_eq!(
            group
                .resolve(
                    &metadata,
                    &["payments".into(), "_internal".into(), "deleted".into()]
                )
                .unwrap(),
            ["payments"]
        );
        assert_eq!(
            TopicSelector::Names(vec!["_internal".into()])
                .resolve(&metadata, &[])
                .unwrap(),
            ["_internal"]
        );
    }

    #[test]
    fn cap_counts_unique_topics_and_rejects_empty() {
        let names: Vec<_> = (0..51).map(|n| format!("topic-{n}")).collect();
        assert!(TopicSelector::Names(names.clone())
            .resolve(&[], &[])
            .unwrap_err()
            .to_string()
            .contains("maximum is 50"));
        let mut fifty = names[..50].to_vec();
        fifty.push(fifty[0].clone());
        assert_eq!(
            TopicSelector::Names(fifty).resolve(&[], &[]).unwrap().len(),
            50
        );
        assert!(TopicSelector::Names(vec![]).resolve(&[], &[]).is_err());
    }

    #[test]
    fn regex_matches_names_and_group_uses_the_supplied_union() {
        let metadata = vec!["orders-eu".into(), "orders-us".into(), "payments".into()];
        let regex = TopicSelector::Regex(Regex::new(r"^orders-(eu|us)$").unwrap());
        assert_eq!(
            regex.resolve(&metadata, &[]).unwrap(),
            ["orders-eu", "orders-us"]
        );
        let group = TopicSelector::ConsumedBy("billing".into());
        assert_eq!(
            group
                .resolve(
                    &metadata,
                    &["payments".into(), "orders-eu".into(), "payments".into()]
                )
                .unwrap(),
            ["orders-eu", "payments"]
        );
    }

    #[test]
    fn cap_applies_to_resolved_regex_and_group_topics() {
        let metadata: Vec<_> = (0..51).map(|n| format!("orders-{n}")).collect();
        let regex = TopicSelector::Regex(Regex::new("^orders-").unwrap());
        assert!(regex.resolve(&metadata, &[]).is_err());
        let group = TopicSelector::ConsumedBy("billing".into());
        assert!(group.resolve(&metadata, &metadata).is_err());
    }
}
