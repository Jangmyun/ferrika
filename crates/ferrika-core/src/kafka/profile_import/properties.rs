//! Java client `.properties` files, pasted properties text and kcat /
//! kafkacat configuration (librdkafka keys): one profile per file, named
//! after the file.

use super::common::{finish, Context, Draft};
use super::ImportReport;
use crate::kafka::profile::parse_properties;

pub(super) fn parse(text: &str, ctx: &Context<'_>) -> ImportReport {
    let mut draft = Draft::new(ctx.file_stem());
    draft.props = parse_properties(text)
        .into_iter()
        .map(|(key, value)| (key, ctx.expand(&value)))
        .collect();
    let mut report = ImportReport::default();
    if draft.props.is_empty() {
        report
            .warnings
            .push(format!("'{}' holds no properties", ctx.origin));
        return report;
    }
    match finish(draft, ctx) {
        Ok(candidate) => report.candidates.push(candidate),
        Err(skipped) => report.skipped.push(skipped),
    }
    report
}
