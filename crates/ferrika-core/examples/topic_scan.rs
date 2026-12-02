//! Demonstrates a bounded multi-topic scan against a broker.
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ferrika_core::kafka::config::KafkaClientConfig;
use ferrika_core::kafka::consumer::{scan_topics, ScanOptions};
use ferrika_core::kafka::filter::MessageFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let broker = args.next().ok_or("expected broker and topic names")?;
    let topics: Vec<String> = args.collect();
    if topics.is_empty() {
        return Err("expected topic names".into());
    }
    let filter = MessageFilter::new();
    let mut records = Vec::new();
    let summary = scan_topics(&KafkaClientConfig::new(broker), &topics, ScanOptions {
        filter: &filter, text_filter: None, expression: None, decoder: None, mask: false, mask_before_filter: false,
        max_matches: None, idle_timeout: Duration::from_secs(15),
    }, &AtomicBool::new(false), |record| {
        records.push(serde_json::json!({"topic": record.message.topic, "partition": record.message.partition, "offset": record.message.offset}));
    }).await?;
    if !summary.complete {
        return Err("scan incomplete".into());
    }
    for record in records {
        println!("{record}");
    }
    for (topic, count) in summary.topics {
        eprintln!("{topic} {} {}", count.scanned, count.matched);
    }
    Ok(())
}
