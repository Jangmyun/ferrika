//! Samples a topic's records for schema inference
//! ([`ferrika_core::codec::schema_infer`]): the newest records across the
//! partitions by default, or from the beginning or a point in time, read
//! once up to the end captured before reading, without a consumer group.
//!
//! The policy (export gate, masking) is the caller's: the samples are
//! record data, and the schema built from them holds field names and,
//! when asked for, enum values.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use ferrika_core::codec::schema_infer::{Added, Sampler};
use ferrika_core::error::{KafkaError, KafkaResult};
use ferrika_core::kafka::bounded_read::{
    read_ranges, topic_watermarks, BoundedReadOptions, PartitionRange, TopicMarks,
};
use ferrika_core::kafka::config::KafkaClientConfig;
use ferrika_core::kafka::consumer::{ConsumedMessage, KafkaConsumerClient, Lookup};

/// Most records one sample may read.
pub const MAX_SAMPLE: usize = 100_000;

/// Where the sample starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleStart {
    /// The newest records, spread over the partitions.
    Latest,
    /// The oldest records still in the topic.
    Beginning,
    /// The first records at or after this epoch millisecond.
    Timestamp(i64),
}

/// What to sample.
#[derive(Debug, Clone)]
pub struct SampleRequest {
    pub topic: String,
    /// Only this partition.
    pub partition: Option<i32>,
    pub start: SampleStart,
    /// Records to read at most (capped at [`MAX_SAMPLE`]).
    pub max_records: usize,
    /// Sample the record keys instead of the values.
    pub keys: bool,
}

/// What the sampled records held.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SampleStats {
    /// Records read.
    pub read: u64,
    /// Values (or keys) parsed and used.
    pub used: u64,
    /// Records without a value (or key).
    pub empty: u64,
    /// Values that are not JSON.
    pub not_json: u64,
    /// Values in Schema Registry wire format...
    pub schema_encoded: u64,
    /// ...with these schema ids.
    pub schema_ids: Vec<u32>,
}

/// A sampled topic.
#[derive(Debug)]
pub struct TopicSample {
    pub sampler: Sampler,
    pub stats: SampleStats,
    /// Set when the read did not cover what it planned (timeouts,
    /// unavailable partitions).
    pub partial: Option<String>,
}

/// Reads the sample and folds it into a [`Sampler`].
pub async fn sample_topic(
    config: &KafkaClientConfig,
    request: &SampleRequest,
) -> KafkaResult<TopicSample> {
    let max = request.max_records.clamp(1, MAX_SAMPLE);
    let marks = topic_watermarks(config, &request.topic, request.partition).await?;
    let starts = match request.start {
        SampleStart::Timestamp(ts) => Some(time_starts(config, &marks, ts).await?),
        SampleStart::Latest | SampleStart::Beginning => None,
    };
    let ranges = plan_sample(&marks, request.start, starts.as_ref(), max);
    let opts = BoundedReadOptions::with_max_records(max);
    let mut read = read_ranges(config, &ranges, &opts, |_| true).await?;
    read.unavailable = marks.unavailable;
    let partial = read.partial_warning(&request.topic, false);
    let (sampler, stats) = fold(&read.records, request.keys);
    Ok(TopicSample {
        sampler,
        stats,
        partial,
    })
}

/// Per partition, the first offset at or after `ts` (partitions with no
/// such record are left out). A partition the broker cannot answer for is
/// an error, not a silent gap.
async fn time_starts(
    config: &KafkaClientConfig,
    marks: &TopicMarks,
    ts: i64,
) -> KafkaResult<BTreeMap<i32, i64>> {
    let config = config.clone();
    let topic = marks.topic.clone();
    let partitions: Vec<i32> = marks.marks.keys().copied().collect();
    let found = tokio::task::spawn_blocking(move || {
        let client = KafkaConsumerClient::lookup(&config)?;
        let wanted: Vec<(&str, i32)> = partitions.iter().map(|&p| (topic.as_str(), p)).collect();
        client.offsets_at_time(&wanted, ts, None)
    })
    .await
    .map_err(|e| KafkaError::Consumer(e.to_string()))??;
    let mut starts = BTreeMap::new();
    for ((_, partition), lookup) in found {
        match lookup {
            Lookup::At(offset) => {
                starts.insert(partition, offset);
            }
            Lookup::End => {}
            Lookup::Failed(failure) => {
                return Err(KafkaError::Consumer(format!(
                    "cannot find where partition {partition} starts at the given time: {}",
                    failure.message
                )))
            }
        }
    }
    Ok(starts)
}

/// The ranges to read. From the beginning or a time, each partition from
/// its start up to `max` records (the read stops after `max` in total).
/// Latest: the newest records, `max` split over the partitions so that a
/// partition with fewer records leaves its share to the others.
pub fn plan_sample(
    marks: &TopicMarks,
    start: SampleStart,
    time_starts: Option<&BTreeMap<i32, i64>>,
    max: usize,
) -> Vec<PartitionRange> {
    let max = i64::try_from(max).unwrap_or(i64::MAX);
    let range = |partition: i32, start: i64, end: i64| PartitionRange {
        topic: marks.topic.clone(),
        partition,
        start,
        end,
    };
    let mut ranges = Vec::new();
    match start {
        SampleStart::Beginning | SampleStart::Timestamp(_) => {
            for (&p, &(low, high)) in &marks.marks {
                let from = match (start, time_starts) {
                    (SampleStart::Timestamp(_), Some(starts)) => match starts.get(&p) {
                        Some(&offset) => offset.clamp(low, high),
                        None => continue,
                    },
                    _ => low,
                };
                ranges.push(range(p, from, high.min(from.saturating_add(max))));
            }
        }
        SampleStart::Latest => {
            // Smallest partitions first: what they cannot fill goes to the rest.
            let mut sizes: Vec<(i64, i32, i64)> = marks
                .marks
                .iter()
                .map(|(&p, &(low, high))| ((high - low).max(0), p, high))
                .collect();
            sizes.sort();
            let mut left = max;
            let mut remaining = sizes.len() as i64;
            for (available, p, high) in sizes {
                let share = (left + remaining - 1) / remaining.max(1);
                let take = available.min(share);
                left -= take;
                remaining -= 1;
                ranges.push(range(p, high - take, high));
            }
            ranges.sort_by_key(|r| r.partition);
        }
    }
    ranges.retain(|r| r.start < r.end);
    ranges
}

/// Folds the records' values (or keys) into a sampler. Plain-text keys are
/// taken as strings; plain-text values are counted as not JSON.
pub fn fold(records: &[ConsumedMessage], keys: bool) -> (Sampler, SampleStats) {
    let mut sampler = Sampler::new();
    let mut stats = SampleStats::default();
    let mut ids = BTreeSet::new();
    for record in records {
        stats.read += 1;
        let bytes = if keys { &record.key } else { &record.payload };
        let Some(bytes) = bytes.as_deref() else {
            stats.empty += 1;
            continue;
        };
        match sampler.add_payload(bytes, keys) {
            Added::Used => stats.used += 1,
            Added::NotJson => stats.not_json += 1,
            Added::SchemaEncoded(id) => {
                stats.schema_encoded += 1;
                ids.insert(id);
            }
        }
    }
    stats.schema_ids = ids.into_iter().collect();
    (sampler, stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marks(parts: &[(i32, i64, i64)]) -> TopicMarks {
        TopicMarks {
            topic: "t".into(),
            marks: parts.iter().map(|&(p, l, h)| (p, (l, h))).collect(),
            unavailable: Vec::new(),
        }
    }

    fn spans(ranges: &[PartitionRange]) -> Vec<(i32, i64, i64)> {
        ranges
            .iter()
            .map(|r| (r.partition, r.start, r.end))
            .collect()
    }

    #[test]
    fn latest_spreads_the_sample_and_refills_small_partitions() {
        let m = marks(&[(0, 0, 1000), (1, 0, 10), (2, 50, 50), (3, 100, 1000)]);
        let ranges = plan_sample(&m, SampleStart::Latest, None, 100);
        // Partition 1 has only 10, partition 2 none: 0 and 3 share the rest.
        assert_eq!(spans(&ranges), [(0, 955, 1000), (1, 0, 10), (3, 955, 1000)]);
        let total: i64 = ranges.iter().map(|r| r.end - r.start).sum();
        assert_eq!(total, 100);
    }

    #[test]
    fn latest_on_a_small_topic_reads_all_of_it() {
        let m = marks(&[(0, 5, 8), (1, 0, 2)]);
        let ranges = plan_sample(&m, SampleStart::Latest, None, 500);
        assert_eq!(spans(&ranges), [(0, 5, 8), (1, 0, 2)]);
    }

    #[test]
    fn beginning_and_time_start_where_asked() {
        let m = marks(&[(0, 10, 1000), (1, 0, 5)]);
        let ranges = plan_sample(&m, SampleStart::Beginning, None, 100);
        assert_eq!(spans(&ranges), [(0, 10, 110), (1, 0, 5)]);
        let starts = BTreeMap::from([(0, 500)]);
        let ranges = plan_sample(&m, SampleStart::Timestamp(1), Some(&starts), 100);
        // Partition 1 has nothing at or after the time.
        assert_eq!(spans(&ranges), [(0, 500, 600)]);
    }

    fn record(key: Option<&[u8]>, value: Option<&[u8]>) -> ConsumedMessage {
        ConsumedMessage {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            key: key.map(<[u8]>::to_vec),
            payload: value.map(<[u8]>::to_vec),
            timestamp_ms: None,
            headers: Vec::new(),
            null_headers: Vec::new(),
        }
    }

    #[test]
    fn fold_counts_what_it_cannot_use() {
        let records = [
            record(Some(b"k1"), Some(br#"{"a":1}"#)),
            record(None, None),
            record(Some(b"{\"id\":2}"), Some(b"not json")),
            record(None, Some(&[0, 0, 0, 0, 9, 1])),
            record(None, Some(&[0, 0, 0, 0, 3, 1])),
        ];
        let (sampler, stats) = fold(&records, false);
        assert_eq!(sampler.samples(), 1);
        assert_eq!(
            stats,
            SampleStats {
                read: 5,
                used: 1,
                empty: 1,
                not_json: 1,
                schema_encoded: 2,
                schema_ids: vec![3, 9],
            }
        );
        let (keys, stats) = fold(&records, true);
        assert_eq!(keys.samples(), 2);
        assert_eq!(stats.empty, 3);
    }
}
