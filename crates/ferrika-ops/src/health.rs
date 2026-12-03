//! Cluster health checks, shown on the GUI Overview and by `ferrika health`.

use std::time::Duration;

use ferrika_core::error::KafkaResult;
use ferrika_core::kafka::admin::KafkaAdminClient;
use ferrika_core::kafka::config::KafkaClientConfig;
use ferrika_core::model::cluster::{ClusterSnapshot, ConsumerGroupSummary, ConsumerState};

/// How urgent a finding is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub enum Severity {
    Critical,
    Warning,
    Info,
}

/// What a finding links to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub enum HealthTarget {
    Topic(String),
    Group(String),
    Brokers,
    /// One broker, by node id.
    Broker(i32),
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct HealthIssue {
    pub severity: Severity,
    pub message: String,
    pub target: Option<HealthTarget>,
}

/// Leader share at which a broker counts as overloaded (vs. the average).
const LEADER_SKEW_PCT: f64 = 20.0;

/// Topics smaller than this are not checked for uneven partitions.
const SKEW_MIN_RECORDS: i64 = 1000;
/// A partition holding this many times its even share counts as skewed.
const SKEW_FACTOR: f64 = 2.0;

/// Metadata-log records a quorum voter may trail the leader by before it is flagged.
const QUORUM_LAG_RECORDS: i64 = 1000;

/// Findings for `data`, most severe first.
pub fn health_checks(data: &ClusterSnapshot) -> Vec<HealthIssue> {
    let mut issues = Vec::new();
    let mut push = |severity, message: String, target| {
        issues.push(HealthIssue {
            severity,
            message,
            target,
        })
    };

    let offline: Vec<String> = data
        .brokers
        .iter()
        .filter(|b| !b.is_online)
        .map(|b| format!("node {}", b.id))
        .collect();
    if !offline.is_empty() {
        push(
            Severity::Critical,
            format!("Broker offline: {}", offline.join(", ")),
            Some(HealthTarget::Brokers),
        );
    }

    for b in &data.brokers {
        for dir in b.log_dirs.iter().filter(|d| d.error.is_some()) {
            push(
                Severity::Critical,
                format!(
                    "Node {}: log dir {} failed ({})",
                    b.id,
                    dir.path,
                    dir.error.as_deref().unwrap_or_default()
                ),
                Some(HealthTarget::Brokers),
            );
        }
    }

    if let Some(quorum) = &data.quorum {
        let lagging: Vec<String> = quorum
            .voters
            .iter()
            .filter(|v| v.id != quorum.leader_id)
            .filter_map(|v| match quorum.lag(v) {
                None => Some(format!("node {} (no contact)", v.id)),
                Some(n) if n > QUORUM_LAG_RECORDS => Some(format!("node {} ({n} behind)", v.id)),
                _ => None,
            })
            .collect();
        if !lagging.is_empty() {
            push(
                Severity::Warning,
                format!("Metadata quorum voters lagging: {}", lagging.join(", ")),
                Some(HealthTarget::Brokers),
            );
        }
    }

    if !data.reassignments.is_empty() {
        push(
            Severity::Info,
            format!("{} partition move(s) in progress", data.reassignments.len()),
            Some(HealthTarget::Brokers),
        );
    }

    for t in &data.topics {
        let leaderless = t.partitions.iter().filter(|p| p.leader < 0).count();
        if leaderless > 0 {
            push(
                Severity::Critical,
                format!("{}: {leaderless} partition(s) without a leader", t.name),
                Some(HealthTarget::Topic(t.name.clone())),
            );
        }
        let under = t
            .partitions
            .iter()
            .filter(|p| p.isr.len() < p.replicas.len())
            .count();
        if under > 0 {
            push(
                Severity::Warning,
                format!("{}: {under} under-replicated partition(s)", t.name),
                Some(HealthTarget::Topic(t.name.clone())),
            );
        }
    }

    let online: Vec<_> = data.brokers.iter().filter(|b| b.is_online).collect();
    let leaders: usize = online.iter().map(|b| b.partition_leaders).sum();
    if online.len() > 1 && leaders > 0 {
        let average = leaders as f64 / online.len() as f64;
        let skewed: Vec<String> = online
            .iter()
            .filter(|b| (b.partition_leaders as f64 - average) / average * 100.0 >= LEADER_SKEW_PCT)
            .map(|b| format!("node {} leads {}", b.id, b.partition_leaders))
            .collect();
        if !skewed.is_empty() {
            push(
                Severity::Warning,
                format!(
                    "Leadership is uneven ({}, average {average:.0}); rebalance leaders on Brokers",
                    skewed.join(", ")
                ),
                Some(HealthTarget::Brokers),
            );
        }
    }

    let mut idle: Vec<(&str, i64)> = Vec::new();
    for g in &data.consumers {
        // Rates are known from the second poll on; zero with members and lag
        // means the consumers are stuck (or paused).
        if g.active_members > 0 && g.total_lag > 0 && g.consume_rate == Some(0.0) {
            push(
                Severity::Warning,
                format!(
                    "{}: {} member(s) but no progress, lag {}",
                    g.group_id, g.active_members, g.total_lag
                ),
                Some(HealthTarget::Group(g.group_id.clone())),
            );
        } else if g.state == ConsumerState::Empty && g.total_lag > 0 {
            idle.push((&g.group_id, g.total_lag));
        }
    }
    // Idle groups are common (stopped jobs); one line, largest lag first.
    if let Some(&(largest, lag)) = idle.iter().max_by_key(|(_, lag)| *lag) {
        let message = if idle.len() == 1 {
            format!("{largest}: no members, lag {lag}")
        } else {
            format!(
                "{} groups have lag but no members (largest: {largest}, {lag})",
                idle.len()
            )
        };
        push(
            Severity::Info,
            message,
            Some(HealthTarget::Group(largest.to_string())),
        );
    }

    // Records concentrated on a few partitions usually mean a hot key.
    let skewed: Vec<String> = data
        .topics
        .iter()
        .filter(|t| !t.is_internal && t.partitions.len() > 1)
        .filter_map(|t| {
            let counts: Vec<i64> = t
                .partitions
                .iter()
                .map(|p| {
                    ferrika_core::kafka::metrics::partition_depth(p.low_watermark, p.high_watermark)
                })
                .collect();
            let total: i64 = counts.iter().sum();
            if total < SKEW_MIN_RECORDS {
                return None;
            }
            let (ix, max) = counts.iter().enumerate().max_by_key(|(_, c)| **c)?;
            let share = *max as f64 / total as f64;
            let even = 1.0 / counts.len() as f64;
            (share >= even * SKEW_FACTOR).then(|| {
                format!(
                    "{} (partition {} holds {:.0}%)",
                    t.name,
                    t.partitions[ix].partition_id,
                    share * 100.0
                )
            })
        })
        .collect();
    if !skewed.is_empty() {
        push(
            Severity::Info,
            format!("Uneven partitions: {}", skewed.join(", ")),
            None,
        );
    }

    let single: Vec<&str> = data
        .topics
        .iter()
        .filter(|t| !t.is_internal && t.replication_factor < 2 && online.len() > 1)
        .map(|t| t.name.as_str())
        .collect();
    if !single.is_empty() {
        push(
            Severity::Info,
            format!("No redundancy (replication 1): {}", single.join(", ")),
            None,
        );
    }

    // What could not be read: an empty group list may hide idle or lagging
    // groups, so say so instead of reporting a clean bill of health.
    for warning in &data.warnings {
        push(
            Severity::Warning,
            format!("{INCOMPLETE_PREFIX}{warning}"),
            None,
        );
    }

    issues.sort_by_key(|i| i.severity);
    issues
}

/// Starts the message of a finding made from a [`ClusterSnapshot::warnings`]
/// entry: part of the cluster could not be checked.
pub const INCOMPLETE_PREFIX: &str = "Incomplete check: ";

/// Reads what the health checks need from the cluster: brokers, topics, the
/// metadata quorum and each group's lag. Groups carry their summed committed
/// and end offsets, so two snapshots give a consume rate (see
/// `kafka::report::fill_consume_rates`). Shared by `health`, `report` and
/// `lint`.
pub async fn snapshot(
    admin: &KafkaAdminClient,
    config: &KafkaClientConfig,
    profile_name: &str,
) -> KafkaResult<ClusterSnapshot> {
    let timeout = Some(Duration::from_secs(10));
    let mut data =
        ClusterSnapshot::empty(profile_name.to_string(), config.bootstrap_servers.clone());
    data.brokers = admin.list_brokers(timeout)?;
    data.cluster_id = admin.cluster_id(timeout).unwrap_or_default();
    data.topics = admin.list_topic_summaries(timeout)?;
    data.quorum = ferrika_core::kafka::wire::describe_quorum(config).unwrap_or_default();
    // Only offsets are used here: skip the record reads for time lag.
    let (lags, failed) = crate::exporter::scrape(admin, config, false).await;
    let listings = match admin.list_consumer_group_listings(timeout) {
        Ok(listings) => listings,
        Err(e) => {
            data.warnings
                .push(format!("Consumer groups could not be listed: {e}"));
            Vec::new()
        }
    };
    let listed = data.warnings.is_empty();
    data.warnings.extend(lag_warnings(&failed, listed));
    data.consumers = listings
        .into_iter()
        .map(|g| {
            let mine: Vec<_> = lags
                .consumer_lags
                .iter()
                .filter(|l| l.group == g.name)
                .collect();
            let mut topics: Vec<String> = mine.iter().map(|l| l.topic.clone()).collect();
            topics.sort();
            topics.dedup();
            ConsumerGroupSummary {
                group_type: g.group_type,
                state: ConsumerState::from_broker_state(&g.state),
                active_members: g.members.len(),
                target_topics: topics,
                current_offset: mine.iter().map(|l| l.current_offset.max(0)).sum(),
                end_offset: mine.iter().map(|l| l.high_watermark).sum(),
                total_lag: mine.iter().map(|l| l.lag).sum(),
                coordinator_node: "-".to_string(),
                // One sample: stalled consumers need two polls, see the GUI.
                consume_rate: None,
                partitions: Vec::new(),
                group_id: g.name,
            }
        })
        .collect();
    Ok(data)
}

/// What the lag lookup (`failed`, the steps of
/// [`crate::exporter::scrape_cluster_metrics_checked`] that failed) leaves
/// unknown. `listed` is whether the snapshot's own group listing worked; if
/// not, that warning already covers a failed group list here.
pub fn lag_warnings(failed: &[&str], listed: bool) -> Vec<String> {
    failed
        .iter()
        .filter_map(|step| match *step {
            "groups" if listed => {
                Some("Consumer group lag is unknown: the groups could not be listed".to_string())
            }
            "topics" => {
                Some("Consumer group lag is incomplete: the topics could not be listed".to_string())
            }
            "watermarks" => Some(
                "Consumer group lag is incomplete: partition end offsets could not be read"
                    .to_string(),
            ),
            "offsets" => Some(
                "Consumer group lag is incomplete: the committed offsets of some groups could not be read"
                    .to_string(),
            ),
            // Brokers are read (and fail the snapshot) on their own.
            _ => None,
        })
        .collect()
}

/// The webhook body: a readable `text` (Slack, Mattermost) plus the
/// findings as data.
fn webhook_value(
    cluster: &str,
    appeared: &[HealthIssue],
    cleared: &[HealthIssue],
) -> serde_json::Value {
    let mut lines = vec![format!(
        "Ferrika health — {cluster}: {} new, {} cleared",
        appeared.len(),
        cleared.len()
    )];
    for issue in appeared {
        let tag = match issue.severity {
            Severity::Critical => "CRITICAL",
            Severity::Warning => "WARNING",
            Severity::Info => "INFO",
        };
        lines.push(format!("• {tag}: {}", issue.message));
    }
    for issue in cleared {
        lines.push(format!("• CLEARED: {}", issue.message));
    }
    serde_json::json!({
        "text": lines.join("\n"),
        "cluster": cluster,
        "new": appeared,
        "cleared": cleared,
    })
}

/// Puts a `/` between host and query (`https://host?token=x`), so the query
/// is not read as part of the host.
fn with_path(url: &str) -> String {
    let start = url.find("://").map_or(0, |i| i + 3);
    let rest = &url[start..];
    match (rest.find('?'), rest.find('/')) {
        (Some(q), slash) if slash.is_none_or(|s| s > q) => {
            format!("{}/{}", &url[..start + q], &url[start + q..])
        }
        _ => url.to_string(),
    }
}

/// Posts health changes (`appeared` and `cleared` findings of `cluster`) to
/// an incoming webhook (Slack, Mattermost or any endpoint taking JSON).
///
/// Incoming-webhook URLs carry their secret in the path or query, so no
/// error names the URL, and an error answer is reported by its status only
/// (some servers echo the request path in the body).
pub async fn post_webhook(
    url: &str,
    timeout: Duration,
    cluster: &str,
    appeared: &[HealthIssue],
    cleared: &[HealthIssue],
) -> KafkaResult<()> {
    post_webhook_json(url, &webhook_value(cluster, appeared, cleared), timeout).await
}

/// Posts an arbitrary JSON value using the health webhook's timeout and URL rules.
/// Errors omit the webhook URL and response body, which may contain secrets.
pub async fn post_webhook_json(
    url: &str,
    body: &serde_json::Value,
    timeout: Duration,
) -> KafkaResult<()> {
    let url = with_path(url);
    let endpoint = ferrika_core::kafka::http::Endpoint::parse(&url, 80)
        .map_err(|_| ferrika_core::error::KafkaError::config("Invalid webhook URL"))?
        .with_timeout(timeout);
    let path = if url
        .trim_end_matches('/')
        .split("://")
        .nth(1)
        .is_some_and(|r| r.contains('/'))
    {
        ""
    } else {
        "/"
    };
    let body = body.to_string();
    let response = endpoint
        .send("POST", path, "application/json", Some(&body))
        .await?;
    if !response.is_success() {
        return Err(ferrika_core::error::KafkaError::Io(format!(
            "Webhook returned HTTP {}",
            response.status
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_checks_flag_offline_brokers_isr_skew_and_stuck_groups() {
        let mut data = ClusterSnapshot::demo();
        assert!(health_checks(&data)
            .iter()
            .all(|i| i.severity != Severity::Critical));

        data.brokers[1].is_online = false;
        data.topics[0].partitions[0].isr.truncate(1);
        data.topics[0].partitions[0].leader = -1;
        data.brokers[0].partition_leaders = 100;
        data.consumers[0].active_members = 2;
        data.consumers[0].total_lag = 500;
        data.consumers[0].consume_rate = Some(0.0);
        if let Some(q) = data.quorum.as_mut() {
            q.voters[2].log_end_offset = -1;
        }
        data.brokers[2].log_dirs = vec![ferrika_core::model::cluster::LogDirSummary {
            path: "/data/kafka".into(),
            bytes: 0,
            error: Some("KAFKA_STORAGE_ERROR (code 56)".into()),
        }];

        let issues = health_checks(&data);
        assert_eq!(issues[0].severity, Severity::Critical);
        let text: Vec<&str> = issues.iter().map(|i| i.message.as_str()).collect();
        assert!(text.iter().any(|m| m.starts_with("Broker offline: node")));
        assert!(text.iter().any(|m| m.contains("without a leader")));
        assert!(text.iter().any(|m| m.contains("under-replicated")));
        assert!(text.iter().any(|m| m.contains("Leadership is uneven")));
        assert!(text.iter().any(|m| m.contains("no progress")));
        assert!(text.iter().any(|m| m.contains("node 3 (no contact)")));
        assert!(text
            .iter()
            .any(|m| m.contains("log dir /data/kafka failed")));
        // Sorted by severity.
        assert!(issues.windows(2).all(|w| w[0].severity <= w[1].severity));
    }

    #[test]
    fn health_checks_flag_uneven_partitions() {
        let mut data = ClusterSnapshot::demo();
        let t = &mut data.topics[0];
        for (i, p) in t.partitions.iter_mut().enumerate() {
            p.low_watermark = 0;
            p.high_watermark = if i == 0 { 9_000 } else { 100 };
        }
        let name = t.name.clone();
        let issues = health_checks(&data);
        assert!(
            issues
                .iter()
                .any(|i| i.message.starts_with("Uneven partitions") && i.message.contains(&name)),
            "{issues:?}"
        );
    }

    #[test]
    fn single_online_broker_and_zero_leaders_do_not_flag_skew() {
        let mut data = ClusterSnapshot::demo();
        for b in &mut data.brokers {
            b.partition_leaders = 0;
        }
        assert!(!health_checks(&data)
            .iter()
            .any(|i| i.message.contains("Leadership is uneven")));
        for b in data.brokers.iter_mut().skip(1) {
            b.is_online = false;
        }
        data.brokers[0].partition_leaders = 50;
        let issues = health_checks(&data);
        assert!(!issues.iter().any(|i| i.message.contains("Leadership")));
        // Redundancy is not reported when only one broker is online.
        assert!(!issues
            .iter()
            .any(|i| i.message.starts_with("No redundancy")));
    }

    #[test]
    fn idle_groups_are_summarized_by_the_largest_lag() {
        let mut data = ClusterSnapshot::demo();
        data.consumers.clear();
        let mut g = ClusterSnapshot::demo().consumers[0].clone();
        g.active_members = 0;
        g.state = ConsumerState::Empty;
        g.consume_rate = None;
        for (name, lag) in [("g-small", 5), ("g-big", 900), ("g-zero", 0)] {
            let mut x = g.clone();
            x.group_id = name.into();
            x.total_lag = lag;
            data.consumers.push(x);
        }
        let idle: Vec<_> = health_checks(&data)
            .into_iter()
            .filter(|i| i.message.contains("no members"))
            .collect();
        assert_eq!(idle.len(), 1);
        assert!(idle[0].message.contains("2 groups"), "{:?}", idle[0]);
        assert!(idle[0].message.contains("g-big, 900"), "{:?}", idle[0]);
        assert_eq!(idle[0].target, Some(HealthTarget::Group("g-big".into())));
    }

    #[test]
    fn empty_cluster_has_no_findings() {
        let data = ClusterSnapshot::empty("c", "h:9092");
        assert!(health_checks(&data).is_empty());
    }

    #[test]
    fn snapshot_warnings_become_incomplete_check_findings() {
        let mut data = ClusterSnapshot::empty("c", "h:9092");
        data.warnings
            .push("Consumer groups could not be listed: timed out".into());
        let issues = health_checks(&data);
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].severity, Severity::Warning);
        assert_eq!(
            issues[0].message,
            "Incomplete check: Consumer groups could not be listed: timed out"
        );
        assert_eq!(issues[0].target, None);
    }

    #[test]
    fn failed_lag_steps_become_warnings() {
        assert!(lag_warnings(&[], true).is_empty());
        // Brokers fail the snapshot itself; nothing to add.
        assert!(lag_warnings(&["brokers"], true).is_empty());
        let w = lag_warnings(&["groups", "watermarks", "offsets"], true);
        assert_eq!(w.len(), 3, "{w:?}");
        assert!(w[0].contains("groups could not be listed"), "{w:?}");
        assert!(w[1].contains("end offsets"), "{w:?}");
        assert!(w[2].contains("committed offsets"), "{w:?}");
        // The snapshot's own failed listing already says the groups are unknown.
        let w = lag_warnings(&["groups", "topics"], false);
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(w[0].contains("topics could not be listed"), "{w:?}");
    }

    #[test]
    fn webhook_query_without_path_gets_one() {
        assert_eq!(with_path("https://h.io?t=1"), "https://h.io/?t=1");
        assert_eq!(with_path("https://h.io/a?t=1"), "https://h.io/a?t=1");
        assert_eq!(with_path("http://h:80"), "http://h:80");
    }

    #[test]
    fn webhook_body_has_slack_text_and_data() {
        let issue = |severity, message: &str| HealthIssue {
            severity,
            message: message.into(),
            target: None,
        };
        let json = webhook_value(
            "prod",
            &[issue(Severity::Critical, "Broker offline: node 2")],
            &[issue(Severity::Warning, "orders: no members, lag 5")],
        );
        assert_eq!(
            json["text"],
            "Ferrika health — prod: 1 new, 1 cleared
• CRITICAL: Broker offline: node 2
• CLEARED: orders: no members, lag 5"
        );
        assert_eq!(json["new"][0]["severity"], "Critical");
        assert_eq!(json["cleared"][0]["message"], "orders: no members, lag 5");
    }

    #[tokio::test]
    async fn posts_arbitrary_json_and_handles_status_and_timeout() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for status in [200, 302, 500] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let body = serde_json::json!({"nested": [1, true, null], "text": "hello"});
            let expected = body.to_string();
            let task = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let mut chunk = [0; 1024];
                loop {
                    let n = socket.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&chunk[..n]);
                    if bytes
                        .windows(4)
                        .position(|w| w == b"\r\n\r\n")
                        .is_some_and(|i| bytes.len() >= i + 4 + expected.len())
                    {
                        break;
                    }
                }
                let request = String::from_utf8(bytes).unwrap();
                assert_eq!(request.split_once("\r\n\r\n").unwrap().1, expected);
                socket.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret").as_bytes()).await.unwrap();
            });
            let result = post_webhook_json(
                &format!("http://user:password@{address}/secret?token=hidden"),
                &body,
                Duration::from_secs(2),
            )
            .await;
            if status == 200 {
                assert!(result.is_ok());
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(&status.to_string()));
                for secret in ["user", "password", "secret", "hidden"] {
                    assert!(!error.contains(secret), "{error}");
                }
            }
            task.await.unwrap();
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let error = post_webhook_json(
            &format!("http://{address}/secret?token=hidden"),
            &serde_json::json!({}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(!error.contains("secret") && !error.contains("hidden"));
        task.await.unwrap();
        let error = post_webhook_json(
            "http://user:password@localhost:invalid-secret/hook",
            &serde_json::json!({}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(!error.contains("invalid-secret"));
    }

    #[tokio::test]
    async fn posts_webhook_and_reports_status_without_response_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let n = socket.read(&mut request).await.unwrap();
            assert!(String::from_utf8_lossy(&request[..n]).starts_with("POST /hook HTTP/1.1"));
            socket.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\nConnection: close\r\n\r\nsecret").await.unwrap();
        });
        let error = post_webhook(
            &format!("http://{address}/hook"),
            Duration::from_secs(5),
            "prod",
            &[],
            &[],
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(error.contains("403"));
        assert!(!error.contains("secret"));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn post_webhook_sends_the_health_body_verbatim() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let expected = r#"{"text":"Ferrika health — prod: 0 new, 0 cleared","cluster":"prod","new":[],"cleared":[]}"#;
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            let mut chunk = [0; 1024];
            while !bytes.ends_with(expected.as_bytes()) {
                let n = socket.read(&mut chunk).await.unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&chunk[..n]);
            }
            let request = String::from_utf8(bytes).unwrap().to_lowercase();
            assert!(request.contains("content-type: application/json"));
            assert!(request.contains(&format!("content-length: {}", expected.len())));
            socket
                .write_all(
                    b"HTTP/1.1 204 No Content
Connection: close

",
                )
                .await
                .unwrap();
        });
        post_webhook(
            &format!("http://{address}/hook"),
            Duration::from_secs(5),
            "prod",
            &[],
            &[],
        )
        .await
        .unwrap();
        task.await.unwrap();
    }
}
