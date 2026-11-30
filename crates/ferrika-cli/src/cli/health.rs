//! `ferrika health`: the Overview's health checks for scripts and CI, and
//! with `--watch` a small alerting loop (`--webhook` posts what changed).

use std::collections::BTreeMap;
use std::time::Duration;

use clap::{Args, ValueEnum};
use colored::Colorize;

use crate::cli::{output, GlobalOpts, OutputFormat};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::admin::KafkaAdminClient;
use crate::model::cluster::ClusterSnapshot;
use crate::ops::health::{health_checks, HealthIssue, Severity};

/// `Debug` is written by hand: an incoming-webhook URL carries its secret in
/// the path.
#[derive(Args, Clone)]
pub struct HealthArgs {
    /// Exit with an error when a finding is at least this severe
    #[arg(long, value_enum, default_value_t = FailOn::Critical)]
    pub fail_on: FailOn,
    /// Check again every SECONDS and report only findings that appear or
    /// clear. Runs until stopped; an unreachable cluster is a finding too.
    #[arg(long, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(5..))]
    pub watch: Option<u64>,
    /// POST findings as JSON with a `text` field (Slack, Microsoft Teams and
    /// Mattermost incoming webhooks). With --watch, only changes are sent.
    #[arg(long, value_name = "URL")]
    pub webhook: Option<String>,
    /// Lowest severity to report with --watch or --webhook
    #[arg(long, value_enum, default_value_t = MinSeverity::Warning)]
    pub min_severity: MinSeverity,
}

impl std::fmt::Debug for HealthArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealthArgs")
            .field("fail_on", &self.fail_on)
            .field("watch", &self.watch)
            .field("webhook", &self.webhook.as_ref().map(|_| "<redacted>"))
            .field("min_severity", &self.min_severity)
            .finish()
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum MinSeverity {
    Critical,
    Warning,
    Info,
}

impl MinSeverity {
    pub(crate) fn admits(self, severity: Severity) -> bool {
        let limit = match self {
            MinSeverity::Critical => Severity::Critical,
            MinSeverity::Warning => Severity::Warning,
            MinSeverity::Info => Severity::Info,
        };
        severity <= limit
    }
}

#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailOn {
    Critical,
    Warning,
    Info,
    /// Never fail; only report.
    Never,
}

impl FailOn {
    /// How many of `severities` are at or above this level.
    pub(crate) fn failing(self, severities: impl Iterator<Item = Severity>) -> usize {
        let threshold = match self {
            FailOn::Critical => Severity::Critical,
            FailOn::Warning => Severity::Warning,
            FailOn::Info => Severity::Info,
            FailOn::Never => return 0,
        };
        severities.filter(|s| *s <= threshold).count()
    }

    /// Whether a check that could not read `warnings` part(s) of the cluster
    /// ends with [`crate::cli::INCOMPLETE_EXIT_CODE`] (when no finding fails
    /// first). Only `never` lets it pass.
    pub(crate) fn fails_incomplete(self, warnings: usize) -> bool {
        warnings > 0 && self != FailOn::Never
    }
}

pub async fn run(args: HealthArgs, global: &GlobalOpts) -> KafkaResult<()> {
    if let Some(seconds) = args.watch {
        return watch(&args, global, Duration::from_secs(seconds)).await;
    }
    let data = snapshot(global).await?;
    let issues = health_checks(&data);
    if global.format == OutputFormat::Json {
        output::print_json(&issues)?;
    } else if issues.is_empty() {
        println!("{} No problems found.", "✔".green().bold());
    } else {
        for issue in &issues {
            println!("{} {}", severity_tag(issue.severity), issue.message);
        }
    }
    if let Some(url) = &args.webhook {
        let shown: Vec<HealthIssue> = issues
            .iter()
            .filter(|i| args.min_severity.admits(i.severity))
            .cloned()
            .collect();
        if !shown.is_empty() {
            post_webhook(
                url,
                global.http_timeout(),
                &cluster_name(global),
                &shown,
                &[],
            )
            .await?;
        }
    }

    let failing = args.fail_on.failing(issues.iter().map(|i| i.severity));
    if failing > 0 {
        return Err(KafkaError::Check(format!(
            "{failing} finding(s) at or above the --fail-on level"
        )));
    }
    if args.fail_on.fails_incomplete(data.warnings.len()) {
        eprintln!(
            "{} {} part(s) of the cluster could not be checked (exit status {}).",
            "Incomplete:".yellow().bold(),
            data.warnings.len(),
            crate::cli::INCOMPLETE_EXIT_CODE
        );
        crate::cli::report_incomplete();
    }
    Ok(())
}

pub(crate) fn severity_tag(severity: Severity) -> colored::ColoredString {
    match severity {
        Severity::Critical => "CRITICAL".red().bold(),
        Severity::Warning => "WARNING ".yellow().bold(),
        Severity::Info => "INFO    ".bright_black(),
    }
}

fn cluster_name(global: &GlobalOpts) -> String {
    global
        .resolved_profile_name()
        .unwrap_or_else(|| global.resolved_bootstrap_servers())
}

/// Identifies a finding across polls. Counts in the message (lag, records
/// behind) change every poll, so standalone numbers are ignored. Digits that
/// are part of a name (`orders-1`) and node ids (`node 3`) are kept.
fn finding_key(issue: &HealthIssue) -> String {
    let name_char = |c: char| c.is_alphanumeric() || matches!(c, '-' | '_' | '.');
    let chars: Vec<char> = issue.message.chars().collect();
    let mut key = format!("{:?}|", issue.severity);
    let mut i = 0;
    while i < chars.len() {
        let start = i;
        while i < chars.len() && name_char(chars[i]) {
            i += 1;
        }
        if start == i {
            key.push(chars[i]);
            i += 1;
            continue;
        }
        let word: String = chars[start..i].iter().collect();
        let count = word.chars().all(|c| c.is_ascii_digit() || c == '.')
            && !key.to_ascii_lowercase().ends_with("node ");
        key.push_str(if count { "#" } else { &word });
    }
    key
}

/// What appeared and what cleared between two polls.
fn diff_findings(
    before: &BTreeMap<String, HealthIssue>,
    now: &BTreeMap<String, HealthIssue>,
) -> (Vec<HealthIssue>, Vec<HealthIssue>) {
    let appeared = now
        .iter()
        .filter(|(k, _)| !before.contains_key(*k))
        .map(|(_, i)| i.clone())
        .collect();
    let cleared = before
        .iter()
        .filter(|(k, _)| !now.contains_key(*k))
        .map(|(_, i)| i.clone())
        .collect();
    (appeared, cleared)
}

/// One key for every connection failure, whatever its error text.
const UNREACHABLE_KEY: &str = "unreachable";

/// How far apart two snapshots must be to judge consumer progress: a group
/// that commits every 30 s would look stalled between two 10 s polls.
const PROGRESS_WINDOW_MS: i64 = 60_000;

/// Gives `health --watch` snapshots the consume rates the stalled-consumer
/// check needs (one snapshot has none). Rates come from a baseline at least
/// [`PROGRESS_WINDOW_MS`] old; polls in between reuse the last rates, so a
/// finding does not clear and reappear between windows.
#[derive(Default)]
struct ProgressTracker {
    baseline: Option<(i64, ClusterSnapshot)>,
    rates: BTreeMap<String, f64>,
}

impl ProgressTracker {
    fn apply(&mut self, snapshot: &mut ClusterSnapshot, now_ms: i64) {
        match &self.baseline {
            Some((at, base)) if now_ms - at >= PROGRESS_WINDOW_MS => {
                crate::ops::report::fill_consume_rates(base, *at, snapshot, now_ms);
                self.rates = snapshot
                    .consumers
                    .iter()
                    .filter_map(|g| Some((g.group_id.clone(), g.consume_rate?)))
                    .collect();
                self.baseline = Some((now_ms, snapshot.clone()));
            }
            Some(_) => {
                for g in snapshot
                    .consumers
                    .iter_mut()
                    .filter(|g| g.consume_rate.is_none())
                {
                    g.consume_rate = self.rates.get(&g.group_id).copied();
                }
            }
            None => self.baseline = Some((now_ms, snapshot.clone())),
        }
    }
}

/// One line of `health --watch` under `-f json`: a finding that appeared
/// or cleared at `time`.
fn watch_event(time: &str, event: &str, issue: &HealthIssue) -> serde_json::Value {
    serde_json::json!({
        "time": time,
        "event": event,
        "severity": issue.severity,
        "message": issue.message,
        "target": issue.target,
    })
}

async fn watch(args: &HealthArgs, global: &GlobalOpts, every: Duration) -> KafkaResult<()> {
    let cluster = cluster_name(global);
    let mut progress = ProgressTracker::default();
    let mut before: BTreeMap<String, HealthIssue> = BTreeMap::new();
    // The findings as the webhook last reported them.
    let mut notified: BTreeMap<String, HealthIssue> = BTreeMap::new();
    let json = global.format == OutputFormat::Json;
    // Under -f json stdout is JSON Lines (one change per line), so the
    // banner goes to stderr.
    let banner = format!(
        "Watching {} every {}s (Ctrl+C to stop)…",
        cluster.cyan(),
        every.as_secs()
    );
    if json {
        eprintln!("{banner}");
    } else {
        println!("{banner}");
    }
    loop {
        let polled = snapshot(global).await.map(|mut data| {
            progress.apply(&mut data, crate::kafka::clock::now_ms());
            health_checks(&data)
        });
        let now: BTreeMap<String, HealthIssue> = match polled {
            Ok(issues) => issues
                .into_iter()
                .filter(|i| args.min_severity.admits(i.severity))
                .map(|i| (finding_key(&i), i))
                .collect(),
            // The previous findings are unknown now, not cleared.
            Err(e) => {
                let mut now = before.clone();
                now.insert(
                    UNREACHABLE_KEY.to_string(),
                    HealthIssue {
                        severity: Severity::Critical,
                        message: format!("Cannot check the cluster: {e}"),
                        target: None,
                    },
                );
                now
            }
        };
        let (appeared, cleared) = diff_findings(&before, &now);
        let stamp = jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S");
        if json {
            let time = stamp.to_string();
            for (event, issues) in [("appeared", &appeared), ("cleared", &cleared)] {
                for issue in issues.iter() {
                    let line = serde_json::to_string(&watch_event(&time, event, issue))
                        .map_err(|e| KafkaError::Serialization(e.to_string()))?;
                    println!("{line}");
                }
            }
        }
        for issue in appeared.iter().filter(|_| !json) {
            println!("{stamp} {} {}", severity_tag(issue.severity), issue.message);
        }
        for issue in cleared.iter().filter(|_| !json) {
            println!("{stamp} {} {}", "CLEARED ".green().bold(), issue.message);
        }
        if let Some(url) = &args.webhook {
            // Against what the webhook last delivered, so a failed post is
            // sent again on the next poll instead of lost.
            let (appeared, cleared) = diff_findings(&notified, &now);
            if appeared.is_empty() && cleared.is_empty() {
                notified = now.clone();
            } else {
                match post_webhook(url, global.http_timeout(), &cluster, &appeared, &cleared).await
                {
                    Ok(()) => notified = now.clone(),
                    Err(e) => eprintln!(
                        "{stamp} {} {e} (will retry on the next poll)",
                        "Webhook failed:".yellow()
                    ),
                }
            }
        }
        before = now;
        tokio::time::sleep(every).await;
    }
}

/// The webhook body: a readable `text` plus the findings as data.
fn webhook_body(cluster: &str, appeared: &[HealthIssue], cleared: &[HealthIssue]) -> String {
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
    .to_string()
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

async fn post_webhook(
    url: &str,
    timeout: Duration,
    cluster: &str,
    appeared: &[HealthIssue],
    cleared: &[HealthIssue],
) -> KafkaResult<()> {
    let url = with_path(url);
    let endpoint = crate::kafka::http::Endpoint::parse(&url, 80)?.with_timeout(timeout);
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
    let body = webhook_body(cluster, appeared, cleared);
    let response = endpoint
        .send("POST", path, "application/json", Some(&body))
        .await?;
    if !response.is_success() {
        return Err(KafkaError::Io(format!(
            "Webhook returned {}: {}",
            response.status,
            response.error_message()
        )));
    }
    Ok(())
}

/// Reads what the health checks need from the cluster; see
/// [`crate::ops::health::snapshot`].
pub(crate) async fn snapshot(global: &GlobalOpts) -> KafkaResult<ClusterSnapshot> {
    let config = global.to_kafka_config();
    let admin = KafkaAdminClient::new(&config)?;
    crate::ops::health::snapshot(
        &admin,
        &config,
        &global.resolved_profile_name().unwrap_or_default(),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watch_events_are_one_json_object_per_change() {
        let issue = HealthIssue {
            severity: Severity::Critical,
            message: "Broker 2 is offline".into(),
            target: None,
        };
        let event = watch_event("2026-11-23 10:00:00", "appeared", &issue);
        assert_eq!(event["event"], "appeared");
        assert_eq!(event["severity"], "Critical");
        assert_eq!(event["message"], "Broker 2 is offline");
        assert!(event["target"].is_null());
        // One line: JSON Lines for scripts that follow the watch.
        assert!(!serde_json::to_string(&event).unwrap().contains('\n'));
    }

    #[test]
    fn watch_judges_progress_over_a_minute_and_keeps_the_verdict_between() {
        use crate::model::cluster::{ConsumerGroupSummary, ConsumerState};
        let at = |offset: i64| {
            let mut data = ClusterSnapshot::empty("p", "b");
            data.consumers.push(ConsumerGroupSummary {
                group_type: Default::default(),
                group_id: "billing".into(),
                state: ConsumerState::Stable,
                active_members: 2,
                target_topics: vec!["orders".into()],
                current_offset: offset,
                end_offset: 50_000,
                total_lag: 50_000 - offset,
                coordinator_node: "-".into(),
                consume_rate: None,
                partitions: Vec::new(),
            });
            data
        };
        let stalled = |data: &ClusterSnapshot| {
            health_checks(data)
                .iter()
                .any(|i| i.message.contains("no progress"))
        };
        let mut tracker = ProgressTracker::default();
        let mut first = at(100);
        tracker.apply(&mut first, 0);
        assert!(!stalled(&first), "one sample says nothing");
        // 10 s later: too soon to judge.
        let mut early = at(100);
        tracker.apply(&mut early, 10_000);
        assert!(!stalled(&early));
        // A minute later and no commit moved: stalled.
        let mut later = at(100);
        tracker.apply(&mut later, 60_000);
        assert!(stalled(&later));
        // The next poll inside the window keeps that verdict.
        let mut between = at(100);
        tracker.apply(&mut between, 70_000);
        assert!(stalled(&between));
        // Progress over the next window clears it.
        let mut moving = at(900);
        tracker.apply(&mut moving, 120_000);
        assert!(!stalled(&moving));
    }

    #[test]
    fn an_incomplete_check_fails_unless_fail_on_never() {
        assert!(!FailOn::Critical.fails_incomplete(0));
        assert!(FailOn::Critical.fails_incomplete(1));
        assert!(FailOn::Info.fails_incomplete(2));
        assert!(!FailOn::Never.fails_incomplete(1));
    }

    #[test]
    fn debug_output_redacts_the_webhook_url() {
        let cli = <crate::cli::app::Cli as clap::Parser>::try_parse_from([
            "ferrika",
            "health",
            "--webhook",
            "https://hooks.slack.com/services/T0/B0/xoxsecret",
        ])
        .unwrap();
        let shown = format!("{cli:?}");
        assert!(shown.contains("<redacted>"), "{shown}");
        assert!(!shown.contains("xoxsecret"), "{shown}");
    }

    fn issue(severity: Severity, message: &str) -> HealthIssue {
        HealthIssue {
            severity,
            message: message.to_string(),
            target: None,
        }
    }

    #[test]
    fn changing_counts_do_not_make_a_new_finding() {
        let a = issue(Severity::Warning, "orders: no members, lag 120");
        let b = issue(Severity::Warning, "orders: no members, lag 4500");
        assert_eq!(finding_key(&a), finding_key(&b));
        // Names and node ids with digits stay apart.
        assert_ne!(
            finding_key(&issue(
                Severity::Critical,
                "orders-1: 2 partition(s) without a leader"
            )),
            finding_key(&issue(
                Severity::Critical,
                "orders-2: 2 partition(s) without a leader"
            ))
        );
        assert_ne!(
            finding_key(&issue(Severity::Critical, "Broker offline: node 2")),
            finding_key(&issue(Severity::Critical, "Broker offline: node 3"))
        );
        // Log dir failures start with a capital "Node".
        assert_ne!(
            finding_key(&issue(
                Severity::Critical,
                "Node 1: log dir /var/lib/kafka failed (KafkaStorageException)"
            )),
            finding_key(&issue(
                Severity::Critical,
                "Node 2: log dir /var/lib/kafka failed (KafkaStorageException)"
            ))
        );
        assert_eq!(
            finding_key(&issue(
                Severity::Warning,
                "Metadata quorum voters lagging: node 3 (1200 behind)"
            )),
            finding_key(&issue(
                Severity::Warning,
                "Metadata quorum voters lagging: node 3 (5000 behind)"
            ))
        );
        assert_ne!(
            finding_key(&a),
            finding_key(&issue(Severity::Critical, "orders: no members, lag 120"))
        );

        let before = BTreeMap::from([(finding_key(&a), a)]);
        let offline = issue(Severity::Critical, "Broker offline: node 2");
        let now = BTreeMap::from([
            (finding_key(&b), b),
            (finding_key(&offline), offline.clone()),
        ]);
        let (appeared, cleared) = diff_findings(&before, &now);
        assert_eq!(appeared, vec![offline]);
        assert!(cleared.is_empty());
        let (appeared, cleared) = diff_findings(&now, &BTreeMap::new());
        assert!(appeared.is_empty());
        assert_eq!(cleared.len(), 2);
    }

    #[test]
    fn webhook_query_without_path_gets_one() {
        assert_eq!(with_path("https://h.io?t=1"), "https://h.io/?t=1");
        assert_eq!(with_path("https://h.io/a?t=1"), "https://h.io/a?t=1");
        assert_eq!(with_path("http://h:80"), "http://h:80");
    }

    #[test]
    fn webhook_body_has_slack_text_and_data() {
        let body = webhook_body(
            "prod",
            &[issue(Severity::Critical, "Broker offline: node 2")],
            &[issue(Severity::Warning, "orders: no members, lag 5")],
        );
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            json["text"],
            "Ferrika health — prod: 1 new, 1 cleared\n• CRITICAL: Broker offline: node 2\n• CLEARED: orders: no members, lag 5"
        );
        assert_eq!(json["new"][0]["severity"], "Critical");
    }
}
