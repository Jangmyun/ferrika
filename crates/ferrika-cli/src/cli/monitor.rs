use std::time::Duration;

use clap::{Args, Subcommand};
use colored::Colorize;
use comfy_table::{Cell, CellAlignment, Color};

use crate::cli::{output, print_connection_hint, GlobalOpts, OutputFormat};
use crate::error::KafkaError;
use crate::kafka::admin::KafkaAdminClient;
use crate::kafka::consumer::KafkaConsumerClient;
use crate::kafka::metrics::{calculate_partition_lag, PartitionLag};
use crate::model::cluster::{BrokerInfo, ConsumerGroupSummary, GroupType};
use crate::ops::group_lag::SharePartitionLag;

/// Command line arguments for cluster and consumer group monitoring.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct MonitorArgs {
    #[command(subcommand)]
    pub command: MonitorSubcommands,

    /// Continuously refresh terminal view
    #[arg(short = 'w', long, global = true)]
    pub watch: bool,
}

/// Supported subcommands for `ferrika monitor`.
#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum MonitorSubcommands {
    /// Monitor Consumer Group lag across partitions
    Lag {
        /// Target Consumer Group ID (if omitted, lists all consumer groups in cluster)
        group_id: Option<String>,

        /// Filter by specific topic name
        #[arg(short, long)]
        topic: Option<String>,

        /// Refresh interval in seconds when in watch mode
        #[arg(short = 'i', long, default_value_t = 2)]
        interval: u64,
    },
    /// Monitor Kafka cluster brokers, controllers, and partition distribution
    Brokers {
        /// Refresh interval in seconds when in watch mode
        #[arg(short = 'i', long, default_value_t = 2)]
        interval: u64,
    },
    /// Run a lightweight Prometheus metrics exporter HTTP server (Kubernetes ready)
    Export {
        /// Port to bind the Prometheus metrics HTTP server to
        #[arg(short = 'P', long, default_value_t = 9102)]
        port: u16,

        /// Host or IP address to bind to. Defaults to loopback because the
        /// endpoints have no authentication; pass `--host 0.0.0.0` to expose
        /// them (for example inside a Kubernetes pod)
        #[arg(long, default_value = "127.0.0.1")]
        host: String,

        /// Background metrics scrape interval in seconds
        #[arg(short = 'i', long, default_value_t = 15)]
        scrape_interval: u64,
    },
}

/// `--watch` redraws a terminal view; JSON is one snapshot per run.
const WATCH_JSON_ERROR: &str = "--watch redraws a terminal view and has no JSON output; run \
    without --watch for one JSON snapshot (repeat it from a script to poll)";

/// What `monitor export` prints once before serving, under `-f json`.
fn exporter_json(host: &str, port: u16, scrape_interval_secs: u64) -> serde_json::Value {
    serde_json::json!({
        "metrics_url": format!("http://{host}:{port}/metrics"),
        "healthz_url": format!("http://{host}:{port}/healthz"),
        "scrape_interval_secs": scrape_interval_secs,
    })
}

/// Executes the monitor CLI command.
pub async fn run(args: MonitorArgs, global: &GlobalOpts) -> anyhow::Result<()> {
    // If running exporter server, bypass terminal watch loop
    if let MonitorSubcommands::Export {
        port,
        ref host,
        scrape_interval,
    } = args.command
    {
        return handle_export(global, host, port, scrape_interval).await;
    }

    let interval_secs = match &args.command {
        MonitorSubcommands::Lag { interval, .. } | MonitorSubcommands::Brokers { interval } => {
            *interval
        }
        MonitorSubcommands::Export { .. } => unreachable!(),
    };
    let interval = Duration::from_secs(interval_secs.max(1));
    if args.watch && global.format == OutputFormat::Json {
        return Err(KafkaError::config(WATCH_JSON_ERROR).into());
    }

    let mut refreshed = false;
    loop {
        if args.watch {
            // Clear screen and reset cursor to (1,1)
            print!("\x1B[2J\x1B[1;1H");
            let now = chrono_or_simple_time();
            println!(
                "{}",
                format!(
                    "── Ferrika Live Monitor ── [{}] (Refresh: {}s | Ctrl+C to exit) ──",
                    now, interval_secs
                )
                .bright_black()
                .bold()
            );
            println!();
        }

        let result = match &args.command {
            MonitorSubcommands::Lag {
                group_id, topic, ..
            } => handle_lag(global, group_id.as_deref(), topic.as_deref()).await,
            MonitorSubcommands::Brokers { .. } => handle_brokers(global).await,
            MonitorSubcommands::Export { .. } => unreachable!(),
        };
        match result {
            // A live view outlasts a broker timeout or a restart: show the
            // error and try again at the next refresh. A first refresh that
            // fails (no such group, wrong address or credentials) ends it.
            Err(e) if args.watch && refreshed => {
                eprintln!("{} {e}", "✖ Refresh failed:".red());
            }
            other => other?,
        }
        refreshed = true;

        if !args.watch {
            break;
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {},
            _ = tokio::signal::ctrl_c() => {
                eprintln!("\n{}", "Live monitor stopped by user.".yellow());
                break;
            }
        }
    }

    Ok(())
}

async fn handle_brokers(global: &GlobalOpts) -> anyhow::Result<()> {
    let kafka_config = global.to_kafka_config();
    let admin = match KafkaAdminClient::new(&kafka_config) {
        Ok(client) => client,
        Err(err) => {
            print_connection_hint(&global.to_kafka_config(), &err);
            return Err(err.into());
        }
    };

    match admin.list_brokers(None) {
        Ok(brokers) => {
            match global.format {
                OutputFormat::Table | OutputFormat::Csv => {
                    let table_str = render_broker_table(&brokers);
                    println!("{table_str}");
                    println!(
                        "{}",
                        format!("Total Brokers: {}", brokers.len())
                            .bright_black()
                            .italic()
                    );
                }
                OutputFormat::Json => {
                    output::print_json(&brokers)?;
                }
            }
            Ok(())
        }
        Err(err) => {
            print_connection_hint(&global.to_kafka_config(), &err);
            Err(err.into())
        }
    }
}

/// Errors unless `group` is one of the cluster's `groups`.
fn ensure_group_exists(groups: &[String], group: &str) -> Result<(), KafkaError> {
    if groups.iter().any(|g| g == group) {
        Ok(())
    } else {
        Err(KafkaError::config(format!(
            "Consumer group '{group}' does not exist"
        )))
    }
}

/// Errors unless `topic` is among `topics`: a mistyped --topic printed an
/// empty table with a total lag of 0.
fn ensure_topic_exists<'a>(
    mut topics: impl Iterator<Item = &'a str>,
    topic: &str,
) -> Result<(), KafkaError> {
    if topics.any(|t| t == topic) {
        Ok(())
    } else {
        Err(KafkaError::config(format!(
            "Topic '{topic}' does not exist (or is an internal topic)"
        )))
    }
}

async fn handle_lag(
    global: &GlobalOpts,
    group_id: Option<&str>,
    topic_filter: Option<&str>,
) -> anyhow::Result<()> {
    let kafka_config = global.to_kafka_config();
    let admin = match KafkaAdminClient::new(&kafka_config) {
        Ok(client) => client,
        Err(err) => {
            print_connection_hint(&global.to_kafka_config(), &err);
            return Err(err.into());
        }
    };

    if let Some(target_group) = group_id {
        // A group that does not exist has no lag to report; "0" would hide a typo.
        let groups = match admin.list_consumer_groups(None) {
            Ok(g) => g,
            Err(err) => {
                print_connection_hint(&global.to_kafka_config(), &err);
                return Err(err.into());
            }
        };
        ensure_group_exists(&groups, target_group)?;

        // Share groups (KIP-932) have start offsets, not committed offsets.
        if let Ok(Some(GroupType::Share)) =
            crate::kafka::wire::group_type(&kafka_config, target_group)
        {
            return print_share_group_lag(global, target_group, topic_filter).await;
        }

        // Detailed partition lag for a specific consumer group
        let summaries = match admin.list_topic_summaries(None) {
            Ok(s) => s,
            Err(err) => {
                print_connection_hint(&global.to_kafka_config(), &err);
                return Err(err.into());
            }
        };

        if let Some(filter) = topic_filter {
            // Internal topics (__consumer_offsets) are left out of lag.
            ensure_topic_exists(
                summaries
                    .iter()
                    .filter(|t| !t.is_internal)
                    .map(|t| t.name.as_str()),
                filter,
            )?;
        }

        let mut consumer_cfg = kafka_config.clone();
        consumer_cfg.group_id = Some(target_group.to_string());
        let consumer = match KafkaConsumerClient::new(&consumer_cfg) {
            Ok(c) => c,
            Err(err) => {
                print_connection_hint(&global.to_kafka_config(), &err);
                return Err(err.into());
            }
        };

        let mut queried_partitions: Vec<(&str, i32)> = Vec::new();
        for topic in &summaries {
            if topic.is_internal || topic_filter.is_some_and(|filter| topic.name != filter) {
                continue;
            }
            for partition in &topic.partitions {
                queried_partitions.push((&topic.name, partition.partition_id));
            }
        }
        let committed = consumer.fetch_committed_offsets_for(&queried_partitions, None)?;

        // Without --topic, only report topics the group has committed offsets for.
        // Counting every topic in the cluster as unconsumed would inflate the group's lag.
        let consumed_topics: std::collections::HashSet<&str> = committed
            .iter()
            .filter(|(_, offset)| offset.is_some())
            .map(|((topic, _), _)| topic.as_str())
            .collect();

        let mut partition_lags = Vec::new();
        for topic in &summaries {
            if let Some(filter) = topic_filter {
                if topic.name != filter {
                    continue;
                }
            } else if !consumed_topics.contains(topic.name.as_str()) {
                continue;
            }
            if topic.is_internal {
                continue;
            }

            for p in &topic.partitions {
                let (low, high) = consumer
                    .fetch_watermarks_async(&topic.name, p.partition_id, None)
                    .await?;

                let current_offset = committed
                    .get(&(topic.name.clone(), p.partition_id))
                    .copied()
                    .flatten()
                    .unwrap_or(-1);

                let lag = calculate_partition_lag(current_offset, high, low);
                partition_lags.push(PartitionLag {
                    topic: topic.name.clone(),
                    partition: p.partition_id,
                    current_offset,
                    high_watermark: high,
                    low_watermark: low,
                    lag,
                    is_caught_up: lag == 0,
                });
            }
        }

        // How old the first unconsumed record is on each lagging partition.
        let positions: Vec<(String, i32, i64)> = partition_lags
            .iter()
            .filter(|p| p.lag > 0)
            .map(|p| (p.topic.clone(), p.partition, p.current_offset.max(-1)))
            .collect();
        let now = jiff::Timestamp::now().as_millisecond();
        let behind: std::collections::HashMap<(String, i32), i64> =
            crate::kafka::consumer::record_timestamps(
                &kafka_config,
                &positions,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|(k, ts)| (k, (now - ts).max(0)))
            .collect();

        match global.format {
            OutputFormat::Table | OutputFormat::Csv => {
                println!(
                    "{} {}",
                    "Consumer Group:".bright_black(),
                    target_group.cyan().bold()
                );
                let table_str = render_lag_table_with(&partition_lags, &behind);
                println!("{table_str}");

                let total_lag: i64 = partition_lags.iter().map(|p| p.lag).sum();
                println!(
                    "{}",
                    format!("Total Group Lag: {}", total_lag)
                        .bright_white()
                        .bold()
                );
            }
            OutputFormat::Json => {
                let items: Vec<serde_json::Value> = partition_lags
                    .iter()
                    .map(|p| {
                        let mut v = serde_json::to_value(p).unwrap_or_default();
                        if let (Some(obj), Some(ms)) = (
                            v.as_object_mut(),
                            behind.get(&(p.topic.clone(), p.partition)),
                        ) {
                            obj.insert("behind_ms".into(), (*ms).into());
                        }
                        v
                    })
                    .collect();
                output::print_json(&items)?;
            }
        }
    } else {
        // Overview of all consumer groups
        let groups = match admin.list_consumer_groups(None) {
            Ok(g) => g,
            Err(err) => {
                print_connection_hint(&global.to_kafka_config(), &err);
                return Err(err.into());
            }
        };

        // State, members and lag as `health` reads them (this used to show
        // every group as Stable with no lag).
        let group_summaries = match crate::cli::health::snapshot(global).await {
            Ok(snapshot) => {
                // On stderr, so JSON on stdout stays parseable.
                for warning in &snapshot.warnings {
                    eprintln!("{} {warning}", "⚠ Incomplete:".yellow());
                }
                snapshot.consumers
            }
            Err(err) => {
                print_connection_hint(&global.to_kafka_config(), &err);
                return Err(err.into());
            }
        };
        if group_summaries.is_empty() && !groups.is_empty() {
            return Err(KafkaError::Admin(format!(
                "Cannot describe the {} consumer group(s) on the cluster",
                groups.len()
            ))
            .into());
        }

        match global.format {
            OutputFormat::Table | OutputFormat::Csv => {
                let table_str = render_group_list_table(&group_summaries);
                println!("{table_str}");
                println!(
                    "{}",
                    "Tip: Run 'ferrika monitor lag <group-id>' to view detailed partition lag."
                        .bright_black()
                        .italic()
                );
            }
            OutputFormat::Json => {
                output::print_json(&group_summaries)?;
            }
        }
    }

    Ok(())
}

/// `monitor lag` for a share group: its members and, per partition, the
/// start offset, end offset and the lag the broker reports.
async fn print_share_group_lag(
    global: &GlobalOpts,
    group: &str,
    topic_filter: Option<&str>,
) -> anyhow::Result<()> {
    let kafka_config = global.to_kafka_config();
    let description =
        crate::kafka::wire::describe_share_groups(&kafka_config, &[group.to_string()])?
            .into_iter()
            .find(|(name, _)| name == group)
            .map(|(_, result)| result.map_err(KafkaError::admin))
            .transpose()?;
    let mut lags = crate::ops::group_lag::share_group_lag(&kafka_config, group).await?;
    if let Some(filter) = topic_filter {
        lags.retain(|l| l.topic == filter);
    }
    let (state, members) = description
        .map(|d| (d.state, d.members))
        .unwrap_or_default();

    match global.format {
        OutputFormat::Table | OutputFormat::Csv => {
            println!(
                "{} {} {}",
                "Share Group:".bright_black(),
                group.cyan().bold(),
                format!("({state}, {} member(s))", members.len()).bright_black()
            );
            for member in &members {
                let assigned: Vec<String> = member
                    .assignment
                    .iter()
                    .map(|(t, p)| format!("{t}:{p}"))
                    .collect();
                println!("  {} {}", member.label(), assigned.join(",").bright_black());
            }
            println!("{}", render_share_lag_table(&lags));
            if lags.iter().any(|l| l.lag.is_some()) {
                let total: i64 = lags.iter().filter_map(|l| l.lag).sum();
                println!(
                    "{}",
                    format!("Total Group Lag: {total}").bright_white().bold()
                );
            } else if !lags.is_empty() {
                println!(
                    "{}",
                    "The broker does not report share group lag (Kafka 4.2+ does)."
                        .bright_black()
                        .italic()
                );
            }
        }
        OutputFormat::Json => {
            let members: Vec<serde_json::Value> = members
                .iter()
                .map(|m| {
                    let assignment: Vec<serde_json::Value> = m
                        .assignment
                        .iter()
                        .map(|(t, p)| serde_json::json!({"topic": t, "partition": p}))
                        .collect();
                    serde_json::json!({
                        "member_id": m.member_id,
                        "client_id": m.client_id,
                        "host": m.host,
                        "assignment": assignment,
                    })
                })
                .collect();
            output::print_json(&serde_json::json!({
                "group": group,
                "type": GroupType::Share,
                "state": state,
                "members": members,
                "partitions": lags,
            }))?;
        }
    }
    Ok(())
}

/// Start offset, end offset and lag of each partition of a share group.
pub fn render_share_lag_table(lags: &[SharePartitionLag]) -> String {
    let mut table = output::table(vec![
        Cell::new("TOPIC").fg(Color::Cyan),
        Cell::new("PARTITION"),
        Cell::new("START OFFSET"),
        Cell::new("LOG END OFFSET"),
        Cell::new("LAG").fg(Color::Yellow),
    ]);
    let or_dash = |v: Option<i64>| v.map_or_else(|| "-".to_string(), |v| v.to_string());
    for l in lags {
        table.add_row(vec![
            Cell::new(&l.topic).fg(Color::Cyan),
            Cell::new(l.partition).set_alignment(CellAlignment::Right),
            Cell::new(or_dash(l.start_offset)).set_alignment(CellAlignment::Right),
            Cell::new(or_dash(l.end_offset)).set_alignment(CellAlignment::Right),
            Cell::new(match (&l.error, l.lag) {
                (Some(error), _) => error.clone(),
                (None, lag) => or_dash(lag),
            })
            .set_alignment(CellAlignment::Right),
        ]);
    }
    table.to_string()
}

async fn handle_export(
    global: &GlobalOpts,
    host: &str,
    port: u16,
    scrape_interval_secs: u64,
) -> anyhow::Result<()> {
    let kafka_config = global.to_kafka_config();
    let admin = match KafkaAdminClient::new(&kafka_config) {
        Ok(client) => std::sync::Arc::new(client),
        Err(err) => {
            print_connection_hint(&global.to_kafka_config(), &err);
            return Err(err.into());
        }
    };

    let interval = Duration::from_secs(scrape_interval_secs.max(1));

    if global.format == OutputFormat::Json {
        output::print_json(&exporter_json(host, port, scrape_interval_secs))?;
        crate::ops::exporter::start_exporter_server(admin, kafka_config, host, port, interval)
            .await?;
        return Ok(());
    }

    println!(
        "{}",
        "── Ferrika Prometheus Metrics Exporter ──".cyan().bold()
    );
    println!(
        "  {} http://{}:{}/metrics",
        "Metrics URL:".green().bold(),
        host,
        port
    );
    println!(
        "  {} http://{}:{}/healthz",
        "Healthz URL:".green().bold(),
        host,
        port
    );
    println!(
        "  {} {}s",
        "Scrape Interval:".bright_black(),
        scrape_interval_secs
    );
    println!(
        "  {} {}",
        "Bootstrap Servers:".bright_black(),
        global.resolved_bootstrap_servers().cyan()
    );
    println!(
        "{}",
        "Press Ctrl+C to stop the exporter server."
            .bright_black()
            .italic()
    );
    println!();

    crate::ops::exporter::start_exporter_server(admin, kafka_config, host, port, interval).await?;
    Ok(())
}

/// Formats broker metadata into a Catppuccin-styled comfy-table.
pub fn render_broker_table(brokers: &[BrokerInfo]) -> String {
    let mut table = output::table(vec![
        Cell::new("BROKER ID")
            .fg(Color::Cyan)
            .set_alignment(CellAlignment::Right),
        Cell::new("ENDPOINT (HOST:PORT)").fg(Color::Blue),
        Cell::new("ROLE").fg(Color::Magenta),
        Cell::new("LEADERS")
            .fg(Color::Green)
            .set_alignment(CellAlignment::Right),
        Cell::new("REPLICAS")
            .fg(Color::Yellow)
            .set_alignment(CellAlignment::Right),
        Cell::new("STATUS")
            .fg(Color::Green)
            .set_alignment(CellAlignment::Center),
    ]);

    for b in brokers {
        let role_cell = if b.is_controller {
            Cell::new("Controller").fg(Color::Magenta)
        } else {
            Cell::new("Broker").fg(Color::DarkGrey)
        };

        let status_cell = if b.is_online {
            Cell::new("Online").fg(Color::Green)
        } else {
            Cell::new("Offline").fg(Color::Red)
        };

        table.add_row(vec![
            Cell::new(b.id.to_string())
                .fg(Color::Cyan)
                .set_alignment(CellAlignment::Right),
            Cell::new(format!("{}:{}", b.host, b.port)).fg(Color::Blue),
            role_cell,
            Cell::new(b.partition_leaders.to_string())
                .fg(Color::Green)
                .set_alignment(CellAlignment::Right),
            Cell::new(b.replicas_hosted.to_string())
                .fg(Color::Yellow)
                .set_alignment(CellAlignment::Right),
            status_cell.set_alignment(CellAlignment::Center),
        ]);
    }

    table.to_string()
}

/// Formats partition lag details into a color-highlighted table.
#[cfg(test)]
fn render_lag_table(lags: &[PartitionLag]) -> String {
    render_lag_table_with(lags, &std::collections::HashMap::new())
}

use crate::model::format::format_age;

/// `render_lag_table` with a BEHIND column: the age of the first
/// unconsumed record per partition, where known.
pub fn render_lag_table_with(
    lags: &[PartitionLag],
    behind: &std::collections::HashMap<(String, i32), i64>,
) -> String {
    let mut table = output::table(vec![
        Cell::new("TOPIC").fg(Color::Cyan),
        Cell::new("PARTITION")
            .fg(Color::Cyan)
            .set_alignment(CellAlignment::Right),
        Cell::new("CURRENT OFFSET")
            .fg(Color::Blue)
            .set_alignment(CellAlignment::Right),
        Cell::new("LOG END OFFSET")
            .fg(Color::Blue)
            .set_alignment(CellAlignment::Right),
        Cell::new("LAG")
            .fg(Color::Yellow)
            .set_alignment(CellAlignment::Right),
        Cell::new("BEHIND")
            .fg(Color::Yellow)
            .set_alignment(CellAlignment::Right),
        Cell::new("STATUS").set_alignment(CellAlignment::Center),
    ]);

    for p in lags {
        let (lag_color, status_text) = if p.lag == 0 {
            (Color::Green, "OK")
        } else if p.lag < 1000 {
            (Color::Yellow, "WARNING")
        } else {
            (Color::Red, "CRITICAL")
        };

        let current_str = if p.current_offset < 0 {
            "-".to_string()
        } else {
            p.current_offset.to_string()
        };

        table.add_row(vec![
            Cell::new(&p.topic).fg(Color::Cyan),
            Cell::new(p.partition.to_string())
                .fg(Color::Cyan)
                .set_alignment(CellAlignment::Right),
            Cell::new(current_str)
                .fg(Color::Blue)
                .set_alignment(CellAlignment::Right),
            Cell::new(p.high_watermark.to_string())
                .fg(Color::Blue)
                .set_alignment(CellAlignment::Right),
            Cell::new(p.lag.to_string())
                .fg(lag_color)
                .set_alignment(CellAlignment::Right),
            Cell::new(match behind.get(&(p.topic.clone(), p.partition)) {
                Some(ms) if p.lag > 0 => format_age(*ms),
                _ => "-".to_string(),
            })
            .fg(lag_color)
            .set_alignment(CellAlignment::Right),
            Cell::new(status_text)
                .fg(lag_color)
                .set_alignment(CellAlignment::Center),
        ]);
    }

    table.to_string()
}

/// Formats consumer group summary list into a comfy-table.
pub fn render_group_list_table(groups: &[ConsumerGroupSummary]) -> String {
    let mut table = output::table(vec![
        Cell::new("CONSUMER GROUP ID").fg(Color::Cyan),
        Cell::new("TYPE"),
        Cell::new("STATE").fg(Color::Green),
        Cell::new("MEMBERS"),
        Cell::new("TOTAL LAG").fg(Color::Yellow),
    ]);

    for g in groups {
        table.add_row(vec![
            Cell::new(&g.group_id).fg(Color::Cyan),
            Cell::new(g.group_type.as_str()),
            Cell::new(g.state.as_str()).fg(Color::Green),
            Cell::new(g.active_members),
            // Share groups have no committed offsets: `monitor lag <group>`
            // shows their start offsets.
            if g.group_type.has_committed_offsets() {
                Cell::new(g.total_lag).fg(if g.total_lag > 0 {
                    Color::Yellow
                } else {
                    Color::White
                })
            } else {
                Cell::new("-")
            },
        ]);
    }

    table.to_string()
}

fn chrono_or_simple_time() -> String {
    let now = std::time::SystemTime::now();
    let duration = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let total_secs = duration.as_secs();
    let hours = (total_secs / 3600) % 24;
    let mins = (total_secs / 60) % 60;
    let secs = total_secs % 60;
    format!("{:02}:{:02}:{:02} UTC", hours, mins, secs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exporter_json_names_the_urls() {
        let v = exporter_json("0.0.0.0", 9308, 15);
        assert_eq!(v["metrics_url"], "http://0.0.0.0:9308/metrics");
        assert_eq!(v["healthz_url"], "http://0.0.0.0:9308/healthz");
        assert_eq!(v["scrape_interval_secs"], 15);
        assert!(WATCH_JSON_ERROR.starts_with("--watch"));
    }

    #[test]
    fn a_mistyped_topic_is_an_error() {
        let topics = ["orders", "payments"];
        assert!(ensure_topic_exists(topics.iter().copied(), "orders").is_ok());
        let err = ensure_topic_exists(topics.iter().copied(), "order").unwrap_err();
        assert!(err.to_string().contains("'order' does not exist"), "{err}");
    }

    #[test]
    fn group_overview_shows_members_and_lag() {
        let group = ConsumerGroupSummary {
            group_type: Default::default(),
            group_id: "billing".into(),
            state: crate::model::cluster::ConsumerState::Empty,
            active_members: 0,
            target_topics: vec!["orders".into()],
            current_offset: 10,
            end_offset: 52,
            total_lag: 42,
            coordinator_node: "-".into(),
            consume_rate: None,
            partitions: Vec::new(),
        };
        let table = render_group_list_table(&[group]);
        assert!(
            table.contains("TOTAL LAG") && table.contains("MEMBERS"),
            "{table}"
        );
        assert!(table.contains("Empty") && table.contains("42"), "{table}");
        assert!(!table.contains("COORDINATOR"), "{table}");
    }

    #[test]
    fn group_overview_shows_types_and_no_lag_for_share_groups() {
        let mut share = crate::model::cluster::ClusterSnapshot::demo().consumers[0].clone();
        share.group_id = "jobs".into();
        share.group_type = GroupType::Share;
        share.total_lag = 99;
        let mut consumer = share.clone();
        consumer.group_id = "orders".into();
        consumer.group_type = GroupType::Consumer;
        consumer.total_lag = 7;
        let table = render_group_list_table(&[share, consumer]);
        assert!(table.contains("TYPE"), "{table}");
        let share_row = table.lines().find(|l| l.contains("jobs")).unwrap();
        assert!(share_row.contains("share"), "{share_row}");
        assert!(!share_row.contains("99"), "{share_row}");
        let consumer_row = table.lines().find(|l| l.contains("orders")).unwrap();
        assert!(consumer_row.contains("consumer"), "{consumer_row}");
        assert!(consumer_row.contains('7'), "{consumer_row}");
    }

    #[test]
    fn share_lag_table_shows_unknown_values_as_dashes() {
        let rows = [
            SharePartitionLag {
                topic: "orders".into(),
                partition: 0,
                start_offset: Some(40),
                end_offset: Some(100),
                lag: Some(60),
                error: None,
            },
            SharePartitionLag {
                topic: "orders".into(),
                partition: 1,
                start_offset: None,
                end_offset: Some(5),
                lag: None,
                error: None,
            },
        ];
        let table = render_share_lag_table(&rows);
        assert!(table.contains("START OFFSET"), "{table}");
        assert!(table.contains("60"), "{table}");
        assert!(table.contains(" - "), "{table}");
    }

    #[test]
    fn lag_for_a_missing_group_is_an_error() {
        let groups = vec!["a".to_string()];
        assert!(ensure_group_exists(&groups, "a").is_ok());
        assert!(ensure_group_exists(&groups, "b").is_err());
        assert!(ensure_group_exists(&[], "a").is_err());
    }

    #[test]
    fn test_render_broker_table() {
        let brokers = vec![
            BrokerInfo {
                id: 1,
                host: "localhost".into(),
                port: 9092,
                is_controller: true,
                partition_leaders: 8,
                replicas_hosted: 16,
                is_online: true,
                log_dir_bytes: None,
                log_dirs: Vec::new(),
            },
            BrokerInfo {
                id: 2,
                host: "localhost".into(),
                port: 9093,
                is_controller: false,
                partition_leaders: 8,
                replicas_hosted: 16,
                is_online: true,
                log_dir_bytes: None,
                log_dirs: Vec::new(),
            },
        ];

        let output = render_broker_table(&brokers);
        assert!(output.contains("BROKER ID"));
        assert!(output.contains("ENDPOINT"));
        assert!(output.contains("localhost:9092"));
        assert!(output.contains("Controller"));
    }

    #[test]
    fn test_render_lag_table_colors() {
        let lags = vec![
            PartitionLag {
                topic: "orders".into(),
                partition: 0,
                current_offset: 100,
                high_watermark: 100,
                low_watermark: 0,
                lag: 0,
                is_caught_up: true,
            },
            PartitionLag {
                topic: "orders".into(),
                partition: 1,
                current_offset: 50,
                high_watermark: 550,
                low_watermark: 0,
                lag: 500,
                is_caught_up: false,
            },
            PartitionLag {
                topic: "orders".into(),
                partition: 2,
                current_offset: 10,
                high_watermark: 2500,
                low_watermark: 0,
                lag: 2490,
                is_caught_up: false,
            },
        ];

        let output = render_lag_table(&lags);
        assert!(output.contains("OK"));
        assert!(output.contains("WARNING"));
        assert!(output.contains("CRITICAL"));
        assert!(output.contains("2490"));
    }

    #[test]
    fn test_clap_monitor_args_parsing() {
        use clap::Parser;

        #[derive(Parser, Debug)]
        struct TestCli {
            #[command(subcommand)]
            cmd: MonitorSubcommands,
        }

        #[derive(Parser, Debug)]
        struct MonitorCli {
            #[command(flatten)]
            args: MonitorArgs,
        }

        let cli =
            MonitorCli::try_parse_from(["test", "lag", "my-group", "--watch", "--interval", "2"])
                .unwrap();
        assert!(cli.args.watch);
        match cli.args.command {
            MonitorSubcommands::Lag { interval, .. } => assert_eq!(interval, 2),
            _ => panic!("Expected lag command"),
        }

        let cli = TestCli::try_parse_from(["test", "lag", "my-group", "-t", "orders"]).unwrap();
        assert_eq!(
            cli.cmd,
            MonitorSubcommands::Lag {
                group_id: Some("my-group".to_string()),
                topic: Some("orders".to_string()),
                interval: 2,
            }
        );

        let cli = TestCli::try_parse_from(["test", "brokers"]).unwrap();
        assert_eq!(cli.cmd, MonitorSubcommands::Brokers { interval: 2 });

        let cli = TestCli::try_parse_from([
            "test",
            "export",
            "-P",
            "9200",
            "--host",
            "127.0.0.1",
            "-i",
            "30",
        ])
        .unwrap();

        match cli.cmd {
            MonitorSubcommands::Export {
                port,
                host,
                scrape_interval,
            } => {
                assert_eq!(port, 9200);
                assert_eq!(host, "127.0.0.1");
                assert_eq!(scrape_interval, 30);
            }
            _ => panic!("Expected Export subcommand"),
        }
    }
}
