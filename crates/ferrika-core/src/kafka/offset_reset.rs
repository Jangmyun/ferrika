use crate::kafka::consumer::CommitMode;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};

use crate::error::{KafkaError, KafkaResult};
use crate::kafka::admin::KafkaAdminClient;
use crate::kafka::config::KafkaClientConfig;
use crate::kafka::consumer::{KafkaConsumerClient, Lookup};
use crate::model::cluster::GroupType;

/// Supported strategy for resetting consumer group offsets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResetStrategy {
    /// Reset to the earliest available offset (beginning)
    Earliest,
    /// Reset to the latest offset / high watermark (skip all lag)
    Latest,
    /// Reset to an explicit offset number
    Specific(i64),
    /// Shift offset relative to current committed offset (e.g. -100 or +50)
    Shift(i64),
    /// Reset to offset matching an epoch millisecond timestamp
    Timestamp(i64),
}

impl std::fmt::Display for ResetStrategy {
    /// `earliest`, `latest`, `offset 150`, `shift -5`, `timestamp 1700000000000`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResetStrategy::Earliest => write!(f, "earliest"),
            ResetStrategy::Latest => write!(f, "latest"),
            ResetStrategy::Specific(offset) => write!(f, "offset {offset}"),
            ResetStrategy::Shift(delta) => write!(f, "shift {delta:+}"),
            ResetStrategy::Timestamp(ts) => write!(f, "timestamp {ts}"),
        }
    }
}

/// Simulation plan describing the proposed offset changes for a partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetResetPlan {
    /// Consumer group identifier
    pub group_id: String,
    /// Target topic name
    pub topic: String,
    /// Partition number
    pub partition: i32,
    /// Currently committed offset (-1 if not yet committed)
    pub current_offset: i64,
    /// Earliest available offset in this partition
    pub low_watermark: i64,
    /// Latest offset (log end) in this partition
    pub high_watermark: i64,
    /// Calculated new target offset
    pub target_offset: i64,
    /// Difference: target_offset - current_offset
    pub delta: i64,
}

/// Calculates the target offset according to the reset strategy, safely clamped within watermarks.
///
/// [`ResetStrategy::Timestamp`] needs a broker lookup, so callers resolve it to
/// a [`ResetStrategy::Specific`] offset first (see [`prepare_offset_reset`]);
/// left unresolved it means no record at or after the timestamp: the end.
pub fn calculate_target_offset(strategy: &ResetStrategy, current: i64, low: i64, high: i64) -> i64 {
    let effective_current = if current < 0 { low } else { current };

    let raw = match strategy {
        ResetStrategy::Earliest => low,
        ResetStrategy::Latest => high,
        ResetStrategy::Specific(off) => *off,
        ResetStrategy::Shift(delta) => effective_current.saturating_add(*delta),
        ResetStrategy::Timestamp(_) => high,
    };

    raw.clamp(low, high)
}

/// Prepares and simulates the offset reset plans across partitions without modifying cluster state.
pub async fn prepare_offset_reset(
    config: &KafkaClientConfig,
    group_id: &str,
    topic: &str,
    target_partition: Option<i32>,
    strategy: &ResetStrategy,
) -> KafkaResult<Vec<OffsetResetPlan>> {
    // Every read below is bounded by the profile's request timeout (`None`),
    // like the rest of the client: a fixed wait would outlast a profile that
    // asks for less and cut short one that allows more.
    let admin = KafkaAdminClient::new(config)?;
    check_resettable_group(config, &admin, group_id)?;
    let topic_metadata = admin.describe_topic(topic, None)?;

    let mut consumer_cfg = config.clone();
    consumer_cfg = consumer_cfg.with_group_id(group_id.to_string());
    let consumer = KafkaConsumerClient::new(&consumer_cfg)?;

    let mut plans = Vec::new();

    let partitions_to_check: Vec<i32> = match target_partition {
        Some(p) => vec![p],
        None => topic_metadata
            .partitions
            .iter()
            .map(|p| p.partition_id)
            .collect(),
    };

    // The first offset at or after the timestamp, per partition.
    let by_time = match strategy {
        ResetStrategy::Timestamp(ts) => {
            let keys: Vec<(&str, i32)> = partitions_to_check.iter().map(|&p| (topic, p)).collect();
            Some(consumer.offsets_at_time(&keys, *ts, None)?)
        }
        _ => None,
    };

    // A partition whose watermarks or committed offset cannot be read would
    // otherwise get a made-up target (0, or a rewind from "uncommitted"), so
    // any failure refuses the whole plan.
    let mut failures: Vec<(i32, String)> = Vec::new();

    for p in partitions_to_check {
        if !topic_metadata
            .partitions
            .iter()
            .any(|meta| meta.partition_id == p)
        {
            failures.push((p, format!("partition does not exist in '{topic}'")));
            continue;
        }
        let (low, high) = match consumer.fetch_watermarks_async(topic, p, None).await {
            Ok(marks) => marks,
            Err(e) => {
                failures.push((p, format!("cannot read watermarks: {e}")));
                continue;
            }
        };
        let strategy = match &by_time {
            Some(lookups) => match time_target(lookups.get(&(topic.to_string(), p)), high) {
                Ok(offset) => ResetStrategy::Specific(offset),
                Err(why) => {
                    failures.push((p, why));
                    continue;
                }
            },
            None => strategy.clone(),
        };

        let current_committed = match consumer
            .committed_list_for(&[(topic, p)], None)
            .and_then(|tpl| committed_offset_of(&tpl, topic, p))
        {
            Ok(o) => o,
            Err(e) => {
                failures.push((p, format!("cannot read committed offset: {e}")));
                continue;
            }
        };

        let target = calculate_target_offset(&strategy, current_committed, low, high);
        let delta = if current_committed >= 0 {
            target.saturating_sub(current_committed)
        } else {
            target - low
        };

        plans.push(OffsetResetPlan {
            group_id: group_id.to_string(),
            topic: topic.to_string(),
            partition: p,
            current_offset: current_committed,
            low_watermark: low,
            high_watermark: high,
            target_offset: target,
            delta,
        });
    }

    if !failures.is_empty() {
        return Err(plan_failures_error(group_id, topic, &failures));
    }

    Ok(plans)
}

/// The group's committed offset for `topic`/`partition` in a committed-offsets
/// lookup result: `-1` when the group has not committed one, an error when the
/// lookup failed for this partition.
fn committed_offset_of(tpl: &TopicPartitionList, topic: &str, partition: i32) -> KafkaResult<i64> {
    let elem = tpl.find_partition(topic, partition).ok_or_else(|| {
        KafkaError::Offset(format!(
            "no committed-offset result for partition {partition}"
        ))
    })?;
    elem.error()?;
    Ok(match elem.offset() {
        Offset::Offset(o) if o >= 0 => o,
        _ => -1,
    })
}

/// The error refusing a reset plan because some partitions could not be read.
fn plan_failures_error(group_id: &str, topic: &str, failures: &[(i32, String)]) -> KafkaError {
    let details: Vec<String> = failures
        .iter()
        .map(|(p, reason)| format!("partition {p}: {reason}"))
        .collect();
    KafkaError::Offset(format!(
        "refusing to plan an offset reset for group '{group_id}' on '{topic}': {} of the partitions could not be read ({}). No offsets were changed.",
        failures.len(),
        details.join("; ")
    ))
}

/// Refuses an offset reset while the group is consuming: members' own
/// commits would overwrite the reset (or the commit is rejected). `state` is
/// the broker-reported state and member count of the group, `None` when the
/// broker does not know it (a new group: nothing to disturb).
pub fn check_group_idle(group_id: &str, state: Option<(&str, usize)>) -> KafkaResult<()> {
    match state {
        None => Ok(()),
        Some(("Empty" | "Dead", 0)) => Ok(()),
        Some((state, members)) => Err(KafkaError::Offset(format!(
            "consumer group '{group_id}' is {state} with {members} member(s); stop its \
             consumers (the group must be Empty) before resetting its offsets. \
             No offsets were changed."
        ))),
    }
}

/// Refuses a reset that the type of `group_id` rules out, reading the type
/// from the group's coordinator (ListGroups v5). When the type cannot be
/// read (a broker before Kafka 3.8, a security setting the native client does
/// not support, a broker that does not answer), librdkafka's DescribeGroups
/// view decides: it shows consumer-protocol and share groups as `Dead`, so a
/// listed `Dead` group is refused rather than taken for an idle one.
pub fn check_resettable_group(
    config: &KafkaClientConfig,
    admin: &KafkaAdminClient,
    group_id: &str,
) -> KafkaResult<()> {
    let group_type = crate::kafka::wire::group_type(config, group_id).map_err(|e| e.to_string());
    let classic_state = match &group_type {
        Ok(_) => None,
        Err(e) => {
            tracing::debug!(group = group_id, %e, "Group type unknown");
            admin
                .list_classic_group_listings(None)?
                .into_iter()
                .find(|g| g.name == group_id)
                .map(|g| g.state)
        }
    };
    check_group_type_for_reset(group_id, group_type, classic_state.as_deref())
}

/// Whether an offset reset may go on, judged by the group type:
/// `group_type` is the type the coordinator reports (`Ok(None)` for a group
/// it does not know) or why it could not be read; `classic_state` is the
/// state DescribeGroups reports for a listed group, read only when the type
/// is unknown.
pub fn check_group_type_for_reset(
    group_id: &str,
    group_type: Result<Option<GroupType>, String>,
    classic_state: Option<&str>,
) -> KafkaResult<()> {
    match group_type {
        Ok(kind) => {
            check_not_share_group(group_id, kind)?;
            if kind == Some(GroupType::Unknown) {
                return Err(KafkaError::Offset(format!(
                    "'{group_id}' is a group of a type this version of Ferrika does not know;                      its offsets are not reset. No offsets were changed."
                )));
            }
            Ok(())
        }
        Err(reason) if classic_state.is_some_and(|s| s.eq_ignore_ascii_case("dead")) => {
            Err(KafkaError::Offset(format!(
                "cannot tell whether '{group_id}' is idle: its group type could not be read                  ({reason}), and DescribeGroups reports it as Dead, which is how Kafka 4 shows                  consumer-protocol and share groups. No offsets were changed."
            )))
        }
        Err(_) => Ok(()),
    }
}

/// Refuses an offset reset of a share group (KIP-932): share groups have no
/// committed offsets, so committing some would neither move the group nor
/// fail cleanly. Their start offsets are moved with AlterShareGroupOffsets
/// (`kafka-share-groups.sh --reset-offsets`), which Ferrika does not send.
pub fn check_not_share_group(group_id: &str, group_type: Option<GroupType>) -> KafkaResult<()> {
    if group_type == Some(GroupType::Share) {
        return Err(KafkaError::Offset(format!(
            "'{group_id}' is a share group (KIP-932). Share groups have no committed offsets \
             to reset; move their start offsets with `kafka-share-groups.sh --reset-offsets` \
             while the group is empty. No offsets were changed."
        )));
    }
    Ok(())
}

/// The broker-reported state and member count of `group_id`, `None` when
/// the broker does not know the group.
pub fn group_state(
    admin: &KafkaAdminClient,
    group_id: &str,
) -> KafkaResult<Option<(String, usize)>> {
    Ok(admin
        .list_consumer_group_states(None)?
        .into_iter()
        .find(|(name, _, _)| name == group_id)
        .map(|(_, state, members)| (state, members)))
}

/// Atomically commits the calculated target offsets to the Kafka consumer group.
pub fn commit_offset_reset(
    config: &KafkaClientConfig,
    group_id: &str,
    plans: &[OffsetResetPlan],
) -> KafkaResult<()> {
    if plans.is_empty() {
        return Ok(());
    }

    let mut consumer_cfg = config.clone();
    consumer_cfg = consumer_cfg.with_group_id(group_id.to_string());
    let client = KafkaConsumerClient::new(&consumer_cfg)?;

    let offsets: Vec<(&str, i32, i64)> = plans
        .iter()
        .map(|plan| (plan.topic.as_str(), plan.partition, plan.target_offset))
        .collect();
    client.commit(&offsets, CommitMode::Sync)?;

    Ok(())
}

/// The target of a timestamp reset on one partition: the first offset at or
/// after the time, or the end when there is none. A lookup that failed (a
/// moving leader, a timeout) or did not answer is an error, not the end: it
/// would otherwise skip the partition's unread records for good.
fn time_target(lookup: Option<&Lookup>, high: i64) -> Result<i64, String> {
    match lookup {
        Some(Lookup::At(offset)) => Ok(*offset),
        Some(Lookup::End) => Ok(high),
        Some(Lookup::Failed(failure)) => Err(format!(
            "cannot find the offset at the time: {}",
            failure.message
        )),
        None => Err("no answer for the offset at the time".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_time_lookup_refuses_instead_of_moving_to_the_end() {
        assert_eq!(time_target(Some(&Lookup::At(42)), 100), Ok(42));
        assert_eq!(time_target(Some(&Lookup::End), 100), Ok(100));
        assert!(time_target(None, 100).is_err());
        let failed = Lookup::Failed(crate::kafka::consumer::LookupFailure::new(
            "NotLeaderForPartition",
            crate::error::ErrorClass::Retriable,
        ));
        let why = time_target(Some(&failed), 100).unwrap_err();
        assert!(why.contains("NotLeaderForPartition"), "{why}");
    }

    #[test]
    fn reset_fails_closed_when_the_group_type_is_unknown() {
        let ok = |kind, state| check_group_type_for_reset("g", kind, state).is_ok();
        // Type known.
        assert!(ok(Ok(Some(GroupType::Classic)), None));
        assert!(ok(Ok(Some(GroupType::Consumer)), None));
        assert!(ok(Ok(None), None));
        assert!(!ok(Ok(Some(GroupType::Share)), None));
        assert!(!ok(Ok(Some(GroupType::Unknown)), None));
        // Type unknown: a group DescribeGroups calls Dead may be a live
        // consumer-protocol or share group.
        let err = check_group_type_for_reset("g", Err("timed out".into()), Some("Dead"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("timed out") && err.contains("No offsets"),
            "{err}"
        );
        // Classic groups DescribeGroups can see, and unknown groups, go on
        // to the usual checks.
        assert!(ok(Err("old broker".into()), Some("Empty")));
        assert!(ok(Err("old broker".into()), Some("Stable")));
        assert!(ok(Err("old broker".into()), None));
    }

    #[test]
    fn share_groups_are_not_reset() {
        let err = check_not_share_group("jobs", Some(GroupType::Share))
            .unwrap_err()
            .to_string();
        assert!(err.contains("share group"), "{err}");
        assert!(err.contains("No offsets were changed"), "{err}");
        for kind in [None, Some(GroupType::Classic), Some(GroupType::Consumer)] {
            assert!(check_not_share_group("g", kind).is_ok());
        }
    }

    #[test]
    fn test_check_group_idle() {
        assert!(check_group_idle("g", None).is_ok());
        assert!(check_group_idle("g", Some(("Empty", 0))).is_ok());
        assert!(check_group_idle("g", Some(("Dead", 0))).is_ok());
        let err = check_group_idle("g", Some(("Stable", 2)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("Stable with 2 member(s)"));
        assert!(check_group_idle("g", Some(("PreparingRebalance", 1))).is_err());
        assert!(check_group_idle("g", Some(("CompletingRebalance", 0))).is_err());
    }

    #[test]
    fn test_unresolved_timestamp_targets_the_end() {
        // Resolved timestamps arrive as Specific; an unresolved one means no
        // record at or after it, so the group must not be rewound.
        let target = calculate_target_offset(&ResetStrategy::Timestamp(1), 50, 10, 100);
        assert_eq!(target, 100);
    }

    #[test]
    fn test_calculate_target_offset_earliest() {
        let target = calculate_target_offset(&ResetStrategy::Earliest, 50, 10, 100);
        assert_eq!(target, 10);
    }

    #[test]
    fn test_calculate_target_offset_latest() {
        let target = calculate_target_offset(&ResetStrategy::Latest, 50, 10, 100);
        assert_eq!(target, 100);
    }

    #[test]
    fn test_calculate_target_offset_specific_clamped() {
        // Within bounds
        let target = calculate_target_offset(&ResetStrategy::Specific(45), 50, 10, 100);
        assert_eq!(target, 45);

        // Clamped to low
        let target = calculate_target_offset(&ResetStrategy::Specific(5), 50, 10, 100);
        assert_eq!(target, 10);

        // Clamped to high
        let target = calculate_target_offset(&ResetStrategy::Specific(150), 50, 10, 100);
        assert_eq!(target, 100);
    }

    #[test]
    fn test_calculate_target_offset_shift_forward_and_backward() {
        // Shift backward (rewind)
        let target = calculate_target_offset(&ResetStrategy::Shift(-20), 50, 10, 100);
        assert_eq!(target, 30);

        // Shift forward
        let target = calculate_target_offset(&ResetStrategy::Shift(30), 50, 10, 100);
        assert_eq!(target, 80);

        // Shift beyond low clamp
        let target = calculate_target_offset(&ResetStrategy::Shift(-100), 50, 10, 100);
        assert_eq!(target, 10);

        // Shift uncommitted (-1) treats as low
        let target = calculate_target_offset(&ResetStrategy::Shift(15), -1, 10, 100);
        assert_eq!(target, 25);
    }

    #[test]
    fn shift_by_extreme_values_clamps_instead_of_wrapping() {
        let shift = |d, cur| calculate_target_offset(&ResetStrategy::Shift(d), cur, 10, 100);
        assert_eq!(shift(i64::MAX, 50), 100);
        assert_eq!(shift(i64::MAX, i64::MAX), 100);
        assert_eq!(shift(i64::MAX, -1), 100);
        assert_eq!(shift(i64::MIN, 50), 10);
        assert_eq!(shift(i64::MIN, i64::MAX), 10);
    }

    #[test]
    fn test_committed_offset_of_reads_offset_or_uncommitted() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("events", 0, Offset::Offset(42))
            .unwrap();
        tpl.add_partition_offset("events", 1, Offset::Invalid)
            .unwrap();
        assert_eq!(committed_offset_of(&tpl, "events", 0).unwrap(), 42);
        assert_eq!(committed_offset_of(&tpl, "events", 1).unwrap(), -1);
    }

    #[test]
    fn test_committed_offset_of_missing_partition_is_an_error() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("events", 0, Offset::Offset(42))
            .unwrap();
        // A missing result must not read as "uncommitted" (-1).
        assert!(committed_offset_of(&tpl, "events", 3).is_err());
    }

    #[test]
    fn test_plan_failures_error_lists_every_partition() {
        let err = plan_failures_error(
            "grp",
            "events",
            &[
                (1, "cannot read watermarks: timed out".into()),
                (4, "partition does not exist in 'events'".into()),
            ],
        )
        .to_string();
        assert!(err.contains("refusing"));
        assert!(err.contains("partition 1: cannot read watermarks"));
        assert!(err.contains("partition 4: partition does not exist"));
        assert!(err.contains("No offsets were changed"));
    }

    #[test]
    fn test_offset_reset_plan_delta() {
        let plan = OffsetResetPlan {
            group_id: "test-grp".into(),
            topic: "events".into(),
            partition: 0,
            current_offset: 100,
            low_watermark: 0,
            high_watermark: 200,
            target_offset: 80,
            delta: -20,
        };
        assert_eq!(plan.delta, -20);
        assert_eq!(plan.target_offset, 80);
    }
}
