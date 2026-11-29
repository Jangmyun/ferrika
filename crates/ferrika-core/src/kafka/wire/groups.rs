//! Group APIs of Kafka 4: group types in ListGroups v5 (KIP-848), the
//! consumer-protocol group description (`ConsumerGroupDescribe`, KIP-848) and
//! share groups (`ShareGroupDescribe`, `DescribeShareGroupOffsets`, KIP-932).
//!
//! librdkafka's group listing describes groups with `DescribeGroups`, which
//! only knows classic groups: a consumer-protocol or share group comes back
//! as `Dead` without members. These requests fill that gap.

use std::collections::{BTreeMap, HashMap};

use super::{
    check_supported_security, connect_bootstrap, decode_api_versions, decode_find_coordinators,
    describe_error, encode_find_coordinators, error_for_code, unsupported_api, Reader,
    WireConnection, Writer, API_API_VERSIONS, API_FIND_COORDINATOR, API_METADATA,
};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::admin::{GroupListing, GroupMemberListing};
use crate::kafka::config::KafkaClientConfig;
use crate::model::cluster::GroupType;

const API_LIST_GROUPS: i16 = 16;
const API_CONSUMER_GROUP_DESCRIBE: i16 = 69;
const API_SHARE_GROUP_DESCRIBE: i16 = 77;
const API_DESCRIBE_SHARE_GROUP_OFFSETS: i16 = 90;

/// A group as ListGroups reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedGroup {
    pub group_id: String,
    /// `consumer` for classic and consumer-protocol groups, `share` for share
    /// groups, empty for groups that only store offsets.
    pub protocol_type: String,
    /// The group state (ListGroups v4+), `None` on older brokers.
    pub state: Option<String>,
    /// The group type (ListGroups v5+, Kafka 3.8+); [`GroupType::Classic`]
    /// on older brokers, which only have classic groups.
    pub group_type: GroupType,
}

/// The start offset of a share group on one partition
/// (`DescribeShareGroupOffsets`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareGroupOffset {
    pub topic: String,
    pub partition: i32,
    /// The share-partition start offset: records before it are done (acked,
    /// archived). `None` before the group has read the partition.
    pub start_offset: Option<i64>,
    /// The lag the broker reports (DescribeShareGroupOffsets v1, KIP-1226),
    /// `None` when it does not.
    pub lag: Option<i64>,
    /// Why the broker could not answer for this partition.
    pub error: Option<String>,
}

/// One group's description or why it failed, as `(group id, result)`.
pub type GroupDescribeResult = (String, Result<GroupListing, String>);

/// The groups of the brokers that answered ListGroups, and the brokers
/// that did not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupList {
    /// Sorted by group id.
    pub groups: Vec<ListedGroup>,
    /// `(broker "host:port", reason)` of each broker that could not be
    /// asked; the groups it coordinates are missing from `groups`.
    pub unreachable: Vec<(String, String)>,
}

/// Lists every group of the cluster with its type and state: ListGroups (the
/// highest of v3 to v5 the broker offers) to every broker, since each broker
/// reports only the groups it coordinates.
///
/// A broker that cannot be asked is named in [`GroupList::unreachable`];
/// this fails only when no broker answered.
pub fn list_groups(config: &KafkaClientConfig) -> KafkaResult<GroupList> {
    check_supported_security(config)?;
    let mut bootstrap = connect_bootstrap(config)?;
    // Metadata v1 for no topics: just the brokers.
    let metadata = bootstrap.request(API_METADATA, 1, false, &0i32.to_be_bytes())?;
    let mut addrs: Vec<String> = decode_metadata_brokers(&metadata)?
        .into_iter()
        .map(|(_, addr)| addr)
        .collect();
    addrs.sort();
    addrs.dedup();
    if addrs.is_empty() {
        addrs.push(bootstrap.addr.clone());
    }

    let mut bootstrap = Some(bootstrap);
    let mut answers = Vec::with_capacity(addrs.len());
    for addr in addrs {
        let listed = match bootstrap.take() {
            Some(mut conn) if conn.addr == addr => list_groups_on(&mut conn),
            _ => WireConnection::connect(&addr, config)
                .and_then(|mut conn| list_groups_on(&mut conn)),
        };
        answers.push((addr, listed));
    }
    collect_group_lists(answers)
}

/// Joins the ListGroups answers of the brokers; an error only when none
/// answered (the first broker's error).
fn collect_group_lists(
    answers: Vec<(String, KafkaResult<Vec<ListedGroup>>)>,
) -> KafkaResult<GroupList> {
    let mut groups = BTreeMap::new();
    let mut unreachable = Vec::new();
    let mut first_error = None;
    let mut answered = false;
    for (addr, listed) in answers {
        match listed {
            Ok(listed) => {
                answered = true;
                for group in listed {
                    groups.insert(group.group_id.clone(), group);
                }
            }
            Err(e) => {
                unreachable.push((addr, e.to_string()));
                first_error.get_or_insert(e);
            }
        }
    }
    match first_error {
        Some(e) if !answered => Err(e),
        _ => Ok(GroupList {
            groups: groups.into_values().collect(),
            unreachable,
        }),
    }
}

/// The type of `group`, asking only its coordinator; `None` when the
/// cluster does not know the group.
pub fn group_type(config: &KafkaClientConfig, group: &str) -> KafkaResult<Option<GroupType>> {
    check_supported_security(config)?;
    let mut bootstrap = connect_bootstrap(config)?;
    let response = bootstrap.request(
        API_FIND_COORDINATOR,
        4,
        true,
        &encode_find_coordinators(&[group.to_string()]),
    )?;
    let addr = match decode_find_coordinators(&response)?.into_iter().next() {
        Some((_, Ok(addr))) => addr,
        Some((_, Err(reason))) => {
            return Err(KafkaError::admin(format!(
                "No coordinator for group '{group}': {reason}"
            )))
        }
        None => {
            return Err(KafkaError::admin(format!(
                "No coordinator for group '{group}'"
            )))
        }
    };
    let mut conn = if addr == bootstrap.addr {
        bootstrap
    } else {
        WireConnection::connect(&addr, config)?
    };
    Ok(list_groups_on(&mut conn)?
        .into_iter()
        .find(|g| g.group_id == group)
        .map(|g| g.group_type))
}

/// ListGroups on one broker at the highest version from 3 to 5 it offers.
fn list_groups_on(conn: &mut WireConnection) -> KafkaResult<Vec<ListedGroup>> {
    let apis = api_versions(conn)?;
    let version = highest_version(&apis, API_LIST_GROUPS, 3, 5)
        .ok_or_else(|| unsupported_api(API_LIST_GROUPS, 3, "listing groups (ListGroups)"))?;
    let response = conn.request(API_LIST_GROUPS, version, true, &encode_list_groups(version))?;
    decode_list_groups(&response, version)
}

/// Describes consumer-protocol (KIP-848) groups with ConsumerGroupDescribe
/// (v0 or v1, Kafka 4.0+), asking each group's coordinator.
pub fn describe_consumer_groups(
    config: &KafkaClientConfig,
    groups: &[String],
) -> KafkaResult<Vec<GroupDescribeResult>> {
    describe_groups(config, groups, DescribeKind::Consumer)
}

/// Describes share groups (KIP-932) with ShareGroupDescribe v1 (Kafka 4.1+),
/// asking each group's coordinator.
pub fn describe_share_groups(
    config: &KafkaClientConfig,
    groups: &[String],
) -> KafkaResult<Vec<GroupDescribeResult>> {
    describe_groups(config, groups, DescribeKind::Share)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DescribeKind {
    Consumer,
    Share,
}

impl DescribeKind {
    fn api(self) -> (i16, i16, i16, &'static str) {
        match self {
            DescribeKind::Consumer => (
                API_CONSUMER_GROUP_DESCRIBE,
                0,
                1,
                "describing consumer-protocol groups (ConsumerGroupDescribe, Kafka 4.0+)",
            ),
            DescribeKind::Share => (
                API_SHARE_GROUP_DESCRIBE,
                1,
                1,
                "describing share groups (ShareGroupDescribe, Kafka 4.1+)",
            ),
        }
    }

    fn group_type(self) -> GroupType {
        match self {
            DescribeKind::Consumer => GroupType::Consumer,
            DescribeKind::Share => GroupType::Share,
        }
    }
}

fn describe_groups(
    config: &KafkaClientConfig,
    groups: &[String],
    kind: DescribeKind,
) -> KafkaResult<Vec<GroupDescribeResult>> {
    let (api, min, max, feature) = kind.api();
    let mut results = Vec::new();
    for_each_coordinator(config, groups, &mut results, |conn, groups| {
        let version = highest_version(&api_versions(conn)?, api, min, max)
            .ok_or_else(|| unsupported_api(api, min, feature))?;
        let response = conn.request(api, version, true, &encode_describe_groups(groups))?;
        decode_describe_groups(&response, kind, version)
    })?;
    Ok(results)
}

/// The start offsets of share group `group` on every partition it has read
/// (DescribeShareGroupOffsets v0 or v1, Kafka 4.1+), sorted by topic and
/// partition.
pub fn describe_share_group_offsets(
    config: &KafkaClientConfig,
    group: &str,
) -> KafkaResult<Vec<ShareGroupOffset>> {
    let mut results = Vec::new();
    for_each_coordinator(
        config,
        &[group.to_string()],
        &mut results,
        |conn, groups| {
            let version =
                highest_version(&api_versions(conn)?, API_DESCRIBE_SHARE_GROUP_OFFSETS, 0, 1)
                    .ok_or_else(|| {
                        unsupported_api(
                            API_DESCRIBE_SHARE_GROUP_OFFSETS,
                            0,
                            "share group offsets (DescribeShareGroupOffsets, Kafka 4.1+)",
                        )
                    })?;
            let response = conn.request(
                API_DESCRIBE_SHARE_GROUP_OFFSETS,
                version,
                true,
                &encode_describe_share_group_offsets(groups),
            )?;
            decode_describe_share_group_offsets(&response, version)
        },
    )?;
    match results.into_iter().find(|(id, _)| id == group) {
        Some((_, Ok(mut offsets))) => {
            offsets.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
            Ok(offsets)
        }
        Some((_, Err(reason))) => Err(KafkaError::admin(format!(
            "Cannot read the offsets of share group '{group}': {reason}"
        ))),
        None => Err(KafkaError::admin(format!(
            "The broker did not answer for share group '{group}'"
        ))),
    }
}

/// Finds the coordinator of each group (FindCoordinator v4) and calls
/// `request` once per coordinator with its groups, collecting
/// `(group, result)` pairs. Groups without a coordinator get an `Err`.
fn for_each_coordinator<T>(
    config: &KafkaClientConfig,
    groups: &[String],
    results: &mut Vec<(String, Result<T, String>)>,
    mut request: impl FnMut(
        &mut WireConnection,
        &[String],
    ) -> KafkaResult<Vec<(String, Result<T, String>)>>,
) -> KafkaResult<()> {
    if groups.is_empty() {
        return Ok(());
    }
    check_supported_security(config)?;
    let mut bootstrap = connect_bootstrap(config)?;
    let response = bootstrap.request(
        API_FIND_COORDINATOR,
        4,
        true,
        &encode_find_coordinators(groups),
    )?;
    let mut by_coordinator: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (group, coordinator) in decode_find_coordinators(&response)? {
        match coordinator {
            Ok(addr) => by_coordinator.entry(addr).or_default().push(group),
            Err(reason) => results.push((group, Err(format!("no coordinator: {reason}")))),
        }
    }
    let mut connections = HashMap::new();
    connections.insert(bootstrap.addr.clone(), bootstrap);
    for (addr, groups) in by_coordinator {
        let conn = match connections.entry(addr) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let conn = WireConnection::connect(e.key(), config)?;
                e.insert(conn)
            }
        };
        results.extend(request(conn, &groups)?);
    }
    Ok(())
}

/// The API list of the connected broker (ApiVersions v0).
fn api_versions(conn: &mut WireConnection) -> KafkaResult<Vec<(i16, i16, i16)>> {
    let body = conn.request(API_API_VERSIONS, 0, false, &[])?;
    decode_api_versions(&body)
}

/// The highest version of `api_key` within `min..=max` that the broker offers.
fn highest_version(apis: &[(i16, i16, i16)], api_key: i16, min: i16, max: i16) -> Option<i16> {
    let &(_, lo, hi) = apis.iter().find(|(key, _, _)| *key == api_key)?;
    let version = hi.min(max);
    (version >= min && version >= lo).then_some(version)
}

/// `(node id, "host:port")` of each broker in a Metadata v1 response.
fn decode_metadata_brokers(body: &[u8]) -> KafkaResult<Vec<(i32, String)>> {
    let mut r = Reader::new(body);
    let mut brokers = Vec::new();
    for _ in 0..r.array_len()? {
        let node_id = r.i32()?;
        let host = r.nullable_string()?.unwrap_or_default();
        let port = r.i32()?;
        let _rack = r.nullable_string()?;
        brokers.push((node_id, format!("{host}:{port}")));
    }
    Ok(brokers)
}

/// ListGroups v3 to v5 without filters: every group, every state and type.
fn encode_list_groups(version: i16) -> Vec<u8> {
    let mut w = Writer::default();
    if version >= 4 {
        w.compact_len(0); // states filter
    }
    if version >= 5 {
        w.compact_len(0); // types filter
    }
    w.uvarint(0); // request tagged fields
    w.0
}

fn decode_list_groups(body: &[u8], version: i16) -> KafkaResult<Vec<ListedGroup>> {
    let mut r = Reader::new(body);
    let _throttle_ms = r.i32()?;
    let error_code = r.i16()?;
    if error_code != 0 {
        return Err(error_for_code(error_code, None));
    }
    let mut groups = Vec::new();
    for _ in 0..r.compact_array_len()? {
        let group_id = r.compact_nullable_string()?.unwrap_or_default();
        let protocol_type = r.compact_nullable_string()?.unwrap_or_default();
        let state = if version >= 4 {
            r.compact_nullable_string()?
        } else {
            None
        };
        let group_type = if version >= 5 {
            GroupType::from_broker(&r.compact_nullable_string()?.unwrap_or_default())
        } else {
            GroupType::Classic
        };
        r.skip_tagged_fields()?;
        groups.push(ListedGroup {
            group_id,
            protocol_type,
            state,
            group_type,
        });
    }
    r.skip_tagged_fields()?;
    Ok(groups)
}

/// ConsumerGroupDescribe v0/v1 and ShareGroupDescribe v1 share this request.
fn encode_describe_groups(groups: &[String]) -> Vec<u8> {
    let mut w = Writer::default();
    w.compact_len(groups.len());
    for group in groups {
        w.compact_string(group);
    }
    w.0.push(0); // include_authorized_operations: false
    w.uvarint(0); // request tagged fields
    w.0
}

/// The `Assignment` struct: topic id, topic name and partitions per topic.
fn read_assignment(r: &mut Reader<'_>) -> KafkaResult<Vec<(String, i32)>> {
    let mut assigned = Vec::new();
    for _ in 0..r.compact_array_len()? {
        let _topic_id = r.take(16)?;
        let topic = r.topic_name()?;
        for _ in 0..r.compact_array_len()? {
            assigned.push((topic.clone(), r.i32()?));
        }
        r.skip_tagged_fields()?;
    }
    r.skip_tagged_fields()?;
    Ok(assigned)
}

/// Decodes a ConsumerGroupDescribe (v0/v1) or ShareGroupDescribe (v1)
/// response into listings; a group the broker could not describe gets an
/// `Err` with the reason.
fn decode_describe_groups(
    body: &[u8],
    kind: DescribeKind,
    version: i16,
) -> KafkaResult<Vec<GroupDescribeResult>> {
    let mut r = Reader::new(body);
    let _throttle_ms = r.i32()?;
    let mut groups = Vec::new();
    for _ in 0..r.compact_array_len()? {
        let error_code = r.i16()?;
        let error_message = r.compact_nullable_string()?;
        let name = r.compact_nullable_string()?.unwrap_or_default();
        let state = r.compact_nullable_string()?.unwrap_or_default();
        let _group_epoch = r.i32()?;
        let _assignment_epoch = r.i32()?;
        let _assignor = r.compact_nullable_string()?;
        let mut members = Vec::new();
        for _ in 0..r.compact_array_len()? {
            let member_id = r.compact_nullable_string()?.unwrap_or_default();
            if kind == DescribeKind::Consumer {
                let _instance_id = r.compact_nullable_string()?;
            }
            let _rack = r.compact_nullable_string()?;
            let _member_epoch = r.i32()?;
            let client_id = r.compact_nullable_string()?.unwrap_or_default();
            let host = r.compact_nullable_string()?.unwrap_or_default();
            for _ in 0..r.compact_array_len()? {
                let _subscribed_topic = r.compact_nullable_string()?;
            }
            if kind == DescribeKind::Consumer {
                let _subscribed_regex = r.compact_nullable_string()?;
            }
            let assignment = read_assignment(&mut r)?;
            if kind == DescribeKind::Consumer {
                let _target_assignment = read_assignment(&mut r)?;
                if version >= 1 {
                    let _member_type = r.i8()?;
                }
            }
            r.skip_tagged_fields()?;
            members.push(GroupMemberListing {
                member_id,
                client_id,
                host: host.trim_start_matches('/').to_string(),
                assignment,
            });
        }
        let _authorized_operations = r.i32()?;
        r.skip_tagged_fields()?;
        let result = if error_code == 0 {
            Ok(GroupListing {
                name: name.clone(),
                state,
                members,
                group_type: kind.group_type(),
            })
        } else {
            Err(describe_error(error_code, error_message.as_deref()))
        };
        groups.push((name, result));
    }
    r.skip_tagged_fields()?;
    Ok(groups)
}

/// DescribeShareGroupOffsets v0/v1 for every partition (null topic list).
fn encode_describe_share_group_offsets(groups: &[String]) -> Vec<u8> {
    let mut w = Writer::default();
    w.compact_len(groups.len());
    for group in groups {
        w.compact_string(group);
        w.uvarint(0); // topics: null = every topic-partition
        w.uvarint(0); // group tagged fields
    }
    w.uvarint(0); // request tagged fields
    w.0
}

/// One group's start offsets or why they could not be read.
type ShareOffsetsResult = (String, Result<Vec<ShareGroupOffset>, String>);

fn decode_describe_share_group_offsets(
    body: &[u8],
    version: i16,
) -> KafkaResult<Vec<ShareOffsetsResult>> {
    let mut r = Reader::new(body);
    let _throttle_ms = r.i32()?;
    let mut groups = Vec::new();
    for _ in 0..r.compact_array_len()? {
        let group = r.compact_nullable_string()?.unwrap_or_default();
        let mut offsets = Vec::new();
        for _ in 0..r.compact_array_len()? {
            let topic = r.topic_name()?;
            let _topic_id = r.take(16)?;
            for _ in 0..r.compact_array_len()? {
                let partition = r.i32()?;
                let start_offset = r.i64()?;
                let _leader_epoch = r.i32()?;
                let lag = if version >= 1 { r.i64()? } else { -1 };
                let error_code = r.i16()?;
                let error_message = r.compact_nullable_string()?;
                r.skip_tagged_fields()?;
                offsets.push(ShareGroupOffset {
                    topic: topic.clone(),
                    partition,
                    start_offset: (start_offset >= 0).then_some(start_offset),
                    lag: (lag >= 0).then_some(lag),
                    error: (error_code != 0)
                        .then(|| describe_error(error_code, error_message.as_deref())),
                });
            }
            r.skip_tagged_fields()?;
        }
        let error_code = r.i16()?;
        let error_message = r.compact_nullable_string()?;
        r.skip_tagged_fields()?;
        let result = if error_code == 0 {
            Ok(offsets)
        } else {
            Err(describe_error(error_code, error_message.as_deref()))
        };
        groups.push((group, result));
    }
    r.skip_tagged_fields()?;
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compact_string(w: &mut Writer, s: Option<&str>) {
        match s {
            Some(s) => w.compact_string(s),
            None => w.uvarint(0),
        }
    }

    #[test]
    fn list_groups_reads_types_and_states_by_version() {
        assert_eq!(encode_list_groups(5), vec![1, 1, 0]);
        assert_eq!(encode_list_groups(4), vec![1, 0]);
        assert_eq!(encode_list_groups(3), vec![0]);

        let mut w = Writer::default();
        w.i32(0); // throttle
        w.i16(0); // error
        w.compact_len(2);
        for (id, protocol, state, kind) in [
            ("orders", "consumer", "Stable", "Consumer"),
            ("jobs", "share", "Empty", "Share"),
        ] {
            w.compact_string(id);
            w.compact_string(protocol);
            w.compact_string(state);
            w.compact_string(kind);
            w.uvarint(0);
        }
        w.uvarint(0);
        let groups = decode_list_groups(&w.0, 5).unwrap();
        assert_eq!(groups[0].group_type, GroupType::Consumer);
        assert_eq!(groups[0].state.as_deref(), Some("Stable"));
        assert_eq!(groups[1].group_type, GroupType::Share);
        assert_eq!(groups[1].protocol_type, "share");

        // v3: no state, no type, so classic.
        let mut w = Writer::default();
        w.i32(0);
        w.i16(0);
        w.compact_len(1);
        w.compact_string("legacy");
        w.compact_string("consumer");
        w.uvarint(0);
        w.uvarint(0);
        let groups = decode_list_groups(&w.0, 3).unwrap();
        assert_eq!(groups[0].state, None);
        assert_eq!(groups[0].group_type, GroupType::Classic);

        let mut w = Writer::default();
        w.i32(0);
        w.i16(30);
        let err = decode_list_groups(&w.0, 5).unwrap_err();
        assert!(
            err.to_string().contains("GROUP_AUTHORIZATION_FAILED"),
            "{err}"
        );
    }

    #[test]
    fn group_lists_use_the_brokers_that_answered() {
        let group = |id: &str| ListedGroup {
            group_id: id.to_string(),
            protocol_type: "consumer".to_string(),
            state: Some("Stable".to_string()),
            group_type: GroupType::Consumer,
        };
        let list = collect_group_lists(vec![
            ("b:9092".to_string(), Ok(vec![group("orders")])),
            (
                "c:9092".to_string(),
                Err(KafkaError::io("connection refused")),
            ),
            (
                "a:9092".to_string(),
                Ok(vec![group("billing"), group("orders")]),
            ),
        ])
        .unwrap();
        let ids: Vec<&str> = list.groups.iter().map(|g| g.group_id.as_str()).collect();
        assert_eq!(ids, ["billing", "orders"]);
        assert_eq!(list.unreachable.len(), 1);
        assert_eq!(list.unreachable[0].0, "c:9092");
        assert!(list.unreachable[0].1.contains("connection refused"));

        // No broker answered: the first error.
        let err = collect_group_lists(vec![
            ("a:9092".to_string(), Err(KafkaError::io("first"))),
            ("b:9092".to_string(), Err(KafkaError::io("second"))),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("first"), "{err}");
        assert_eq!(
            collect_group_lists(Vec::new()).unwrap(),
            GroupList::default()
        );
    }

    #[test]
    fn highest_version_stays_in_both_ranges() {
        let apis = [(16, 0, 5), (69, 0, 1), (77, 1, 1), (90, 0, 0)];
        assert_eq!(highest_version(&apis, 16, 3, 5), Some(5));
        assert_eq!(highest_version(&apis, 69, 0, 1), Some(1));
        assert_eq!(highest_version(&apis, 77, 1, 1), Some(1));
        assert_eq!(highest_version(&apis, 90, 0, 1), Some(0));
        // Kafka 4.0 only had ShareGroupDescribe v0 (early access).
        assert_eq!(highest_version(&[(77, 0, 0)], 77, 1, 1), None);
        assert_eq!(highest_version(&[(16, 0, 2)], 16, 3, 5), None);
        assert_eq!(highest_version(&apis, 55, 0, 1), None);
    }

    fn write_assignment(w: &mut Writer, topic: &str, partitions: &[i32]) {
        w.compact_len(1);
        w.0.extend_from_slice(&[7u8; 16]); // topic id
        w.compact_string(topic);
        w.compact_len(partitions.len());
        for p in partitions {
            w.i32(*p);
        }
        w.uvarint(0); // topic partitions tagged fields
        w.uvarint(0); // assignment tagged fields
    }

    fn describe_response(kind: DescribeKind, version: i16) -> Vec<u8> {
        let mut w = Writer::default();
        w.i32(0); // throttle
        w.compact_len(2);
        // A described group with one member.
        w.i16(0);
        compact_string(&mut w, None);
        w.compact_string("orders");
        w.compact_string("Stable");
        w.i32(3); // group epoch
        w.i32(3); // assignment epoch
        w.compact_string(if kind == DescribeKind::Share {
            "simple"
        } else {
            "uniform"
        });
        w.compact_len(1);
        w.compact_string("m-1");
        if kind == DescribeKind::Consumer {
            compact_string(&mut w, Some("instance-a"));
        }
        compact_string(&mut w, None); // rack
        w.i32(3); // member epoch
        w.compact_string("billing");
        w.compact_string("/10.0.0.7");
        w.compact_len(1);
        w.compact_string("payments");
        if kind == DescribeKind::Consumer {
            compact_string(&mut w, None); // regex
        }
        write_assignment(&mut w, "payments", &[0, 2]);
        if kind == DescribeKind::Consumer {
            write_assignment(&mut w, "payments", &[0, 1, 2]);
            if version >= 1 {
                w.i8(1);
            }
        }
        w.uvarint(0); // member tagged fields
        w.i32(i32::MIN); // authorized operations
        w.uvarint(0); // group tagged fields
                      // A group the broker could not describe.
        w.i16(69);
        compact_string(&mut w, Some("Group missing is not a consumer group."));
        w.compact_string("missing");
        w.compact_string("");
        w.i32(0);
        w.i32(0);
        w.compact_string("");
        w.compact_len(0);
        w.i32(i32::MIN);
        w.uvarint(0);
        w.uvarint(0); // response tagged fields
        w.0
    }

    #[test]
    fn describes_consumer_and_share_groups() {
        assert_eq!(
            encode_describe_groups(&["a".to_string()]),
            vec![2, 2, b'a', 0, 0]
        );
        for (kind, version) in [
            (DescribeKind::Consumer, 0),
            (DescribeKind::Consumer, 1),
            (DescribeKind::Share, 1),
        ] {
            let groups =
                decode_describe_groups(&describe_response(kind, version), kind, version).unwrap();
            assert_eq!(groups.len(), 2, "{kind:?} v{version}");
            let (name, described) = &groups[0];
            assert_eq!(name, "orders");
            let described = described.as_ref().unwrap();
            assert_eq!(described.state, "Stable");
            assert_eq!(described.group_type, kind.group_type());
            let member = &described.members[0];
            assert_eq!(member.client_id, "billing");
            assert_eq!(member.host, "10.0.0.7");
            // The current assignment, not the target one.
            assert_eq!(
                member.assignment,
                vec![("payments".to_string(), 0), ("payments".to_string(), 2)]
            );
            let (name, failed) = &groups[1];
            assert_eq!(name, "missing");
            assert!(failed.as_ref().unwrap_err().contains("GROUP_ID_NOT_FOUND"));
        }
    }

    #[test]
    fn decodes_share_group_start_offsets() {
        assert_eq!(
            encode_describe_share_group_offsets(&["g".to_string()]),
            vec![2, 2, b'g', 0, 0, 0]
        );
        for version in [0, 1] {
            let mut w = Writer::default();
            w.i32(0);
            w.compact_len(1);
            w.compact_string("g");
            w.compact_len(1);
            w.compact_string("orders");
            w.0.extend_from_slice(&[1u8; 16]);
            w.compact_len(3);
            for (partition, start, lag, error) in
                [(0, 120i64, 5i64, 0i16), (1, -1, -1, 0), (2, -1, -1, 3)]
            {
                w.i32(partition);
                w.0.extend_from_slice(&start.to_be_bytes());
                w.i32(0); // leader epoch
                if version >= 1 {
                    w.0.extend_from_slice(&lag.to_be_bytes());
                }
                w.i16(error);
                compact_string(&mut w, None);
                w.uvarint(0);
            }
            w.uvarint(0); // topic tagged fields
            w.i16(0);
            compact_string(&mut w, None);
            w.uvarint(0); // group tagged fields
            w.uvarint(0);

            let groups = decode_describe_share_group_offsets(&w.0, version).unwrap();
            let offsets = groups[0].1.as_ref().unwrap();
            assert_eq!(offsets[0].start_offset, Some(120));
            assert_eq!(offsets[0].lag, (version >= 1).then_some(5));
            assert_eq!(offsets[1].start_offset, None);
            assert_eq!(offsets[1].error, None);
            assert!(offsets[2]
                .error
                .as_deref()
                .unwrap()
                .contains("UNKNOWN_TOPIC_OR_PARTITION"));
        }
    }

    #[test]
    fn truncated_responses_fail_without_panicking() {
        for (kind, version) in [(DescribeKind::Consumer, 1), (DescribeKind::Share, 1)] {
            let full = describe_response(kind, version);
            for end in 0..full.len() {
                assert!(decode_describe_groups(&full[..end], kind, version).is_err());
            }
        }
        // A huge array count with nothing behind it.
        let mut w = Writer::default();
        w.i32(0);
        w.i16(0);
        w.uvarint(u64::MAX);
        assert!(decode_list_groups(&w.0, 5).is_err());
        let mut w = Writer::default();
        w.i32(0);
        w.uvarint(u64::MAX);
        assert!(decode_describe_share_group_offsets(&w.0, 1).is_err());
        assert!(decode_describe_groups(&w.0, DescribeKind::Consumer, 1).is_err());
    }

    #[test]
    fn oversized_topic_names_are_refused() {
        // One huge name followed by many partitions would be copied into
        // every partition row.
        let long = "t".repeat(250);
        let mut w = Writer::default();
        w.compact_len(1);
        w.0.extend_from_slice(&[7u8; 16]);
        w.compact_string(&long);
        w.compact_len(1_000_000);
        let err = read_assignment(&mut Reader::new(&w.0)).unwrap_err();
        assert!(err.to_string().contains("limit is 249"), "{err}");

        let mut w = Writer::default();
        w.i32(0);
        w.compact_len(1);
        w.compact_string("g");
        w.compact_len(1);
        w.compact_string(&long);
        w.0.extend_from_slice(&[1u8; 16]);
        w.compact_len(1_000_000);
        let err = decode_describe_share_group_offsets(&w.0, 0).unwrap_err();
        assert!(err.to_string().contains("limit is 249"), "{err}");
    }

    #[test]
    fn metadata_brokers_are_listed() {
        let mut w = Writer::default();
        w.i32(2);
        for (id, host) in [(1, "kafka-1"), (2, "kafka-2")] {
            w.i32(id);
            w.string(host);
            w.i32(9092);
            w.nullable_string(None);
        }
        w.i32(1); // controller
        assert_eq!(
            decode_metadata_brokers(&w.0).unwrap(),
            vec![
                (1, "kafka-1:9092".to_string()),
                (2, "kafka-2:9092".to_string())
            ]
        );
    }
}
