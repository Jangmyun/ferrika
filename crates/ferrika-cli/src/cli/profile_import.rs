//! `ferrika profile import`: one profile from a `.properties` file
//! (`NAME -f FILE`), or every connection in another tool's configuration
//! (`--from kaf|kcat|kafka-king|akhq|kafbat|properties [PATH...]`).

use std::path::PathBuf;

use clap::Args;
use colored::Colorize;
use comfy_table::{Cell, Color};
use serde_json::json;

use crate::cli::profile::{carry_over, change_json, report_replaced};
use crate::cli::{output, GlobalOpts, OutputFormat};
use crate::kafka::profile::ProfileStore;
use crate::kafka::profile_import::{
    self, ImportOptions, ImportReport, ImportSource, ProfileCandidate,
};

/// Arguments of `ferrika profile import`.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub struct ProfileImportArgs {
    /// With -f: the profile name. With --from: the files to read (`-` reads
    /// pasted text from standard input); without one, the tool's usual file
    /// (kcat, kaf, kafka-king)
    #[arg(value_name = "NAME|PATH")]
    pub args: Vec<String>,
    /// The .properties file to create profile NAME from
    #[arg(short = 'f', long, conflicts_with = "from")]
    pub file: Option<String>,
    /// Import another tool's connections: properties, kcat, kaf,
    /// kafka-king, akhq, kafbat (Kafbat UI)
    #[arg(long, value_name = "KIND", value_parser = source_parser())]
    pub from: Option<ImportSource>,
    /// Import only these connections (their names in the source; repeat
    /// or separate with commas)
    #[arg(long, value_name = "NAME", value_delimiter = ',')]
    pub only: Vec<String>,
    /// Put this in front of every imported profile name
    #[arg(long, value_name = "TEXT")]
    pub prefix: Option<String>,
    /// Show what would be imported and save nothing
    #[arg(long)]
    pub dry_run: bool,
    /// Replace profiles that have the same name (a read-only profile stays read-only)
    #[arg(long, conflicts_with = "skip_existing")]
    pub overwrite: bool,
    /// Leave profiles that have the same name as they are
    #[arg(long)]
    pub skip_existing: bool,
    /// Resolve ${VAR} and ${VAR:default} placeholders (AKHQ, Kafbat UI)
    /// from this process's environment; otherwise a secret given that
    /// way is left for you to enter
    #[arg(long)]
    pub expand_env: bool,
    /// Print JSON (the same as `-f json` before the command)
    #[arg(long)]
    pub json: bool,
    /// Make it the active profile. With --from: the source's current
    /// connection (kaf), or the only one imported
    #[arg(long = "use")]
    pub set_active: bool,
}

fn source_parser() -> impl clap::builder::TypedValueParser<Value = ImportSource> {
    use clap::builder::TypedValueParser;
    clap::builder::PossibleValuesParser::new(ImportSource::ALL.map(ImportSource::name)).try_map(
        |name| ImportSource::parse(&name).ok_or_else(|| format!("unknown source '{name}'")),
    )
}

/// What happens to a candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Status {
    New,
    Replace,
    Skip,
    Conflict,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::New => "new",
            Status::Replace => "replace",
            Status::Skip => "skip",
            Status::Conflict => "conflict",
        }
    }
}

pub(crate) fn run(
    store: &mut ProfileStore,
    args: ProfileImportArgs,
    global: &GlobalOpts,
) -> anyhow::Result<()> {
    let json = args.json || global.format == OutputFormat::Json;
    match (&args.file, args.from) {
        (Some(file), _) => {
            if let Some(option) = from_only_option(&args) {
                anyhow::bail!("{option} works with --from, not with -f FILE");
            }
            let [name] = args.args.as_slice() else {
                anyhow::bail!("`profile import -f FILE` takes one profile NAME");
            };
            import_one(store, name, file, args.set_active, json)
        }
        (None, Some(source)) => import_from(store, source, &args, json),
        (None, None) => anyhow::bail!(
            "Give `NAME -f FILE` for a .properties file, or `--from KIND [PATH]` for another \
             tool's configuration"
        ),
    }
}

/// The first option given that only `--from` takes; `NAME -f FILE`
/// refuses them.
fn from_only_option(args: &ProfileImportArgs) -> Option<&'static str> {
    [
        (!args.only.is_empty(), "--only"),
        (args.prefix.is_some(), "--prefix"),
        (args.dry_run, "--dry-run"),
        (args.overwrite, "--overwrite"),
        (args.skip_existing, "--skip-existing"),
        (args.expand_env, "--expand-env"),
    ]
    .into_iter()
    .find(|(given, _)| *given)
    .map(|(_, name)| name)
}

/// `profile import NAME -f FILE`: one profile from a .properties file,
/// replacing a profile of that name.
fn import_one(
    store: &mut ProfileStore,
    name: &str,
    file: &str,
    set_active: bool,
    json: bool,
) -> anyhow::Result<()> {
    let text = read_source(file)?;
    let report = profile_import::parse(
        ImportSource::Properties,
        &text,
        file,
        &ImportOptions::default(),
    )?;
    let Some(mut candidate) = report.candidates.into_iter().next() else {
        let reason = report
            .skipped
            .first()
            .map(|s| s.reason.clone())
            .unwrap_or_else(|| "no properties".to_string());
        anyhow::bail!("Cannot import '{file}': {reason}");
    };
    candidate.name = name.to_string();
    candidate.profile.name = name.to_string();
    let mut profile = candidate.profile;
    if let Some(existing) = store.profiles.get(name) {
        report_replaced(name, &carry_over(existing, &mut profile));
    }
    let summary = format!(
        "{} · {}{}",
        profile.bootstrap_servers,
        profile.security_protocol.as_str(),
        profile
            .sasl_mechanism
            .map(|m| format!(" ({})", m.as_str()))
            .unwrap_or_default()
    );
    store.add(profile, set_active);
    store.save()?;
    if json {
        let mut value = change_json(name, "imported");
        value["file"] = file.into();
        value["active"] = set_active.into();
        value["notes"] = json!(candidate.warnings);
        value["missing_secrets"] = json!(candidate.missing_secrets);
        output::print_json(&value)?;
        return Ok(());
    }
    println!(
        "{} Imported profile '{}' from {file}: {summary}",
        "✔".green().bold(),
        name.cyan().bold()
    );
    for note in &candidate.warnings {
        println!("  {} {note}", "!".yellow());
    }
    for missing in &candidate.missing_secrets {
        println!(
            "  {} Not in the file, enter it yourself: {missing}",
            "!".yellow()
        );
    }
    Ok(())
}

/// `-` is standard input; anything else a file. Both limited in size.
fn read_source(path: &str) -> anyhow::Result<String> {
    if path == "-" {
        return Ok(profile_import::read_limited(
            std::io::stdin().lock(),
            "standard input",
        )?);
    }
    Ok(profile_import::read_file(&profile_import::expand_home(
        path,
    ))?)
}

/// The files to read: the given paths, or the tool's usual file.
fn source_paths(source: ImportSource, args: &[String]) -> anyhow::Result<Vec<String>> {
    if args.len() > 1 && !source.takes_several_files() {
        anyhow::bail!("--from {source} reads one file at a time");
    }
    if args.iter().filter(|a| a.as_str() == "-").count() > 1 {
        anyhow::bail!("Standard input (`-`) can be read once");
    }
    if !args.is_empty() {
        return Ok(args.to_vec());
    }
    let candidates = source.default_locations();
    if candidates.is_empty() {
        anyhow::bail!(
            "--from {source} needs a PATH (`-` reads standard input); {}",
            match source {
                ImportSource::Akhq => "AKHQ reads application.yml where it runs (/app/application.yml in its container)",
                ImportSource::Kafbat => "Kafbat UI reads application.yml or KAFKA_CLUSTERS_<n>_* variables where it runs",
                _ => "give the .properties files to read",
            }
        );
    }
    match candidates.iter().find(|p| p.is_file()) {
        Some(found) => Ok(vec![found.display().to_string()]),
        None => anyhow::bail!(
            "No {source} configuration found (looked at {}); give its PATH",
            candidates
                .iter()
                .map(|p: &PathBuf| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn import_from(
    store: &mut ProfileStore,
    source: ImportSource,
    args: &ProfileImportArgs,
    json: bool,
) -> anyhow::Result<()> {
    let paths = source_paths(source, &args.args)?;
    let env = |name: &str| std::env::var(name).ok();
    let options = ImportOptions {
        env: args
            .expand_env
            .then_some(&env as &dyn Fn(&str) -> Option<String>),
    };
    let mut report = ImportReport::default();
    for path in &paths {
        let text = read_source(path)?;
        report.merge(profile_import::parse(source, &text, path, &options)?);
    }
    select(&mut report, &args.only, args.prefix.as_deref())?;

    let statuses: Vec<Status> = report
        .candidates
        .iter()
        .map(|c| match store.profiles.get(&c.name) {
            // The untouched built-in `local` profile is not worth a conflict.
            None => Status::New,
            Some(existing) if is_builtin_default(existing) => Status::New,
            Some(_) if args.overwrite => Status::Replace,
            Some(_) if args.skip_existing => Status::Skip,
            Some(_) => Status::Conflict,
        })
        .collect();
    let conflicts: Vec<&str> = report
        .candidates
        .iter()
        .zip(&statuses)
        .filter(|(_, s)| **s == Status::Conflict)
        .map(|(c, _)| c.name.as_str())
        .collect();
    if !args.dry_run && !conflicts.is_empty() {
        anyhow::bail!(
            "Profiles with these names exist already: {}. Nothing was imported; pass \
             --overwrite, --skip-existing or --prefix, or --only to leave them out",
            conflicts.join(", ")
        );
    }

    let importing: Vec<usize> = statuses
        .iter()
        .enumerate()
        .filter(|(_, s)| matches!(s, Status::New | Status::Replace))
        .map(|(i, _)| i)
        .collect();
    let active = if args.set_active {
        let chosen = active_choice(&report.candidates, &importing);
        if chosen.is_none() {
            eprintln!(
                "  {} --use: the source names no current connection and more than one was \
                 imported; run `ferrika profile use NAME`",
                "!".yellow()
            );
        }
        chosen
    } else {
        None
    };

    if !args.dry_run {
        for &i in &importing {
            let candidate = &report.candidates[i];
            let mut profile = candidate.profile.clone();
            if let Some(existing) = store.profiles.get(&candidate.name) {
                report_replaced(&candidate.name, &carry_over(existing, &mut profile));
            }
            store.add(profile, false);
        }
        if let Some(name) = &active {
            store.set_active(name)?;
        }
        if !importing.is_empty() || active.is_some() {
            store.save()?;
        }
    }

    if json {
        output::print_json(&report_json(
            source,
            &paths,
            &report,
            &statuses,
            args.dry_run,
            active.as_deref(),
        ))?;
        return Ok(());
    }
    print_report(&report, &statuses);
    let count = importing.len();
    if args.dry_run {
        println!(
            "{} Dry run: {count} profile(s) would be imported from {source}; nothing was saved.",
            "i".cyan().bold()
        );
    } else {
        println!(
            "{} Imported {count} profile(s) from {source} ({}).",
            "✔".green().bold(),
            paths.join(", ")
        );
        if let Some(name) = &active {
            println!("  Active profile set to '{}'.", name.cyan());
        }
    }
    if report
        .candidates
        .iter()
        .any(|c| !c.missing_secrets.is_empty())
    {
        println!(
            "  Missing secrets: enter them with `ferrika profile add NAME -b ... --sasl-password-stdin` \
             (and the other --*-stdin options)."
        );
    }
    Ok(())
}

/// Whether `profile` is the `local` profile a new store starts with,
/// unchanged.
fn is_builtin_default(profile: &crate::kafka::profile::ClusterProfile) -> bool {
    ProfileStore::default().profiles.get(&profile.name) == Some(profile)
}

/// Keeps the `--only` connections and puts `--prefix` in front of the
/// names. `--only` matches the name in the source or the profile name.
fn select(report: &mut ImportReport, only: &[String], prefix: Option<&str>) -> anyhow::Result<()> {
    if !only.is_empty() {
        let wanted =
            |c: &ProfileCandidate| only.iter().any(|o| o == &c.source_name || o == &c.name);
        let unknown: Vec<&String> = only
            .iter()
            .filter(|o| {
                !report
                    .candidates
                    .iter()
                    .any(|c| &&c.source_name == o || &&c.name == o)
            })
            .collect();
        report.candidates.retain(wanted);
        if report.candidates.is_empty() {
            anyhow::bail!(
                "None of the --only names are in the source ({})",
                only.join(", ")
            );
        }
        for name in unknown {
            report
                .warnings
                .push(format!("--only {name}: no such connection in the source"));
        }
    }
    if let Some(prefix) = prefix.filter(|p| !p.is_empty()) {
        for candidate in &mut report.candidates {
            candidate.name = format!("{prefix}{}", candidate.name);
            candidate.profile.name = candidate.name.clone();
        }
        profile_import::dedupe_names(&mut report.candidates);
    }
    Ok(())
}

/// The profile `--use` activates: the source's current connection when it
/// was imported, else the only one imported.
fn active_choice(candidates: &[ProfileCandidate], importing: &[usize]) -> Option<String> {
    importing
        .iter()
        .map(|&i| &candidates[i])
        .find(|c| c.active_in_source)
        .or_else(|| match importing {
            [only] => Some(&candidates[*only]),
            _ => None,
        })
        .map(|c| c.name.clone())
}

/// `(set)` when the profile carries secrets, plus what is missing; never
/// the values.
fn secrets_cell(candidate: &ProfileCandidate) -> String {
    let mut parts = Vec::new();
    if candidate.has_secrets() {
        parts.push("(set)".to_string());
    }
    if !candidate.missing_secrets.is_empty() {
        parts.push(format!("missing: {}", candidate.missing_secrets.join(", ")));
    }
    if parts.is_empty() {
        "-".to_string()
    } else {
        parts.join("; ")
    }
}

fn services(candidate: &ProfileCandidate) -> Vec<&'static str> {
    let p = &candidate.profile;
    [
        (p.schema_registry_url.is_some(), "Schema Registry"),
        (p.connect_url.is_some(), "Connect"),
        (p.ksql_url.is_some(), "ksqlDB"),
    ]
    .into_iter()
    .filter(|(has, _)| *has)
    .map(|(_, what)| what)
    .collect()
}

fn security(candidate: &ProfileCandidate) -> String {
    let p = &candidate.profile;
    let mut text = p.security_protocol.as_str().to_string();
    if let Some(m) = p.sasl_mechanism {
        text.push_str(&format!(" ({})", m.as_str()));
    }
    if p.read_only {
        text.push_str(", read-only");
    }
    text
}

fn print_report(report: &ImportReport, statuses: &[Status]) {
    if !report.candidates.is_empty() {
        let mut table = output::table(vec![
            Cell::new("PROFILE").fg(Color::Cyan),
            Cell::new("BOOTSTRAP SERVERS").fg(Color::Cyan),
            Cell::new("SECURITY").fg(Color::Cyan),
            Cell::new("SERVICES").fg(Color::Cyan),
            Cell::new("SECRETS").fg(Color::Cyan),
            Cell::new("STATUS").fg(Color::Cyan),
        ]);
        for (candidate, status) in report.candidates.iter().zip(statuses) {
            let status_cell = match status {
                Status::Conflict => Cell::new("exists").fg(Color::Red),
                Status::Skip => Cell::new("exists, skipped").fg(Color::Yellow),
                Status::Replace => Cell::new("replace").fg(Color::Yellow),
                Status::New => Cell::new("new").fg(Color::Green),
            };
            let services = services(candidate);
            table.add_row(vec![
                Cell::new(&candidate.name),
                Cell::new(&candidate.profile.bootstrap_servers),
                Cell::new(security(candidate)),
                Cell::new(if services.is_empty() {
                    "-".to_string()
                } else {
                    services.join(", ")
                }),
                Cell::new(secrets_cell(candidate)),
                status_cell,
            ]);
        }
        println!("{table}");
    }
    for candidate in &report.candidates {
        for warning in &candidate.warnings {
            println!("  {} {}: {warning}", "!".yellow(), candidate.name);
        }
    }
    for skipped in &report.skipped {
        println!(
            "  {} {} not imported: {}",
            "✘".red(),
            skipped.name,
            skipped.reason
        );
    }
    for warning in &report.warnings {
        println!("  {} {warning}", "!".yellow());
    }
}

/// The JSON of an import: names, addresses and what is set or missing,
/// never secret values or URLs that may carry them.
fn report_json(
    source: ImportSource,
    paths: &[String],
    report: &ImportReport,
    statuses: &[Status],
    dry_run: bool,
    active: Option<&str>,
) -> serde_json::Value {
    let profiles: Vec<serde_json::Value> = report
        .candidates
        .iter()
        .zip(statuses)
        .map(|(c, status)| {
            let p = &c.profile;
            json!({
                "name": c.name,
                "source_name": c.source_name,
                "status": status.as_str(),
                "bootstrap_servers": p.bootstrap_servers,
                "security_protocol": p.security_protocol.as_str(),
                "sasl_mechanism": p.sasl_mechanism.map(|m| m.as_str()),
                "read_only": p.read_only,
                "services": services(c),
                "secrets": if c.has_secrets() { "set" } else { "none" },
                "missing_secrets": c.missing_secrets,
                "warnings": c.warnings,
                "current_in_source": c.active_in_source,
            })
        })
        .collect();
    json!({
        "source": source.name(),
        "files": paths,
        "dry_run": dry_run,
        "profiles": profiles,
        "skipped": report.skipped,
        "warnings": report.warnings,
        "active": active,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::app::Cli;
    use clap::Parser;

    fn parse(args: &[&str]) -> Result<ProfileImportArgs, clap::Error> {
        let cli = Cli::try_parse_from(
            ["ferrika", "profile", "import"]
                .iter()
                .chain(args.iter())
                .copied(),
        )?;
        match cli.command {
            Some(crate::cli::app::Commands::Profile(profile)) => match profile.command {
                crate::cli::profile::ProfileSubcommands::Import(args) => Ok(*args),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_old_form_still_parses() {
        let args = parse(&["cloud", "-f", "client.properties", "--use"]).unwrap();
        assert_eq!(args.args, ["cloud"]);
        assert_eq!(args.file.as_deref(), Some("client.properties"));
        assert!(args.set_active);
        assert_eq!(args.from, None);
    }

    #[test]
    fn from_takes_paths_and_options() {
        let args = parse(&[
            "--from",
            "kaf",
            "/home/u/.kaf/config",
            "--only",
            "prod,dev",
            "--only",
            "qa",
            "--prefix",
            "kaf-",
            "--dry-run",
            "--overwrite",
            "--json",
        ])
        .unwrap();
        assert_eq!(args.from, Some(ImportSource::Kaf));
        assert_eq!(args.args, ["/home/u/.kaf/config"]);
        assert_eq!(args.only, ["prod", "dev", "qa"]);
        assert_eq!(args.prefix.as_deref(), Some("kaf-"));
        assert!(args.dry_run && args.overwrite && args.json);

        let args = parse(&["--from", "kafka-king"]).unwrap();
        assert_eq!(args.from, Some(ImportSource::KafkaKing));
        assert!(args.args.is_empty());
        let args = parse(&["--from", "properties", "a.properties", "b.properties", "-"]).unwrap();
        assert_eq!(args.args.len(), 3);
    }

    #[test]
    fn conflicting_or_misplaced_options_are_refused() {
        assert!(parse(&["--from", "kaf", "--overwrite", "--skip-existing"]).is_err());
        assert!(parse(&["--from", "conduktor"]).is_err());
        assert!(parse(&["x", "-f", "a.properties", "--from", "kaf"]).is_err());
        // Import-only options need --from.
        let legacy = parse(&["x", "-f", "a.properties", "--dry-run"]).unwrap();
        assert_eq!(from_only_option(&legacy), Some("--dry-run"));
        let legacy = parse(&["x", "-f", "a.properties", "--use"]).unwrap();
        assert_eq!(from_only_option(&legacy), None);
        let with_from = parse(&["--from", "kaf", "--skip-existing", "--expand-env"]).unwrap();
        assert_eq!(from_only_option(&with_from), Some("--skip-existing"));
    }

    #[test]
    fn one_file_unless_properties() {
        assert!(source_paths(ImportSource::Kaf, &["a".into(), "b".into()]).is_err());
        assert!(source_paths(ImportSource::Properties, &["a".into(), "b".into()]).is_ok());
        assert!(source_paths(ImportSource::Properties, &["-".into(), "-".into()]).is_err());
        assert!(source_paths(ImportSource::Akhq, &[]).is_err());
    }

    fn kaf_report() -> ImportReport {
        let text = "current-cluster: b\nclusters:\n\
                    - name: a\n  brokers: [a:9092]\n\
                    - name: b\n  brokers: [b:9092]\n  SASL: {mechanism: PLAIN, username: u, password: hunter2-json}\n  schema-registry-url: https://sr\n  schema-registry-credentials: {username: k, password: hunter2-sr}\n\
                    - name: c\n  brokers: [c:9092]\n  SASL: {mechanism: PLAIN, username: u}\n";
        profile_import::parse(ImportSource::Kaf, text, "kaf", &ImportOptions::default()).unwrap()
    }

    #[test]
    fn only_and_prefix() {
        let mut report = kaf_report();
        select(&mut report, &["b".into(), "zz".into()], Some("kaf-")).unwrap();
        assert_eq!(report.candidates.len(), 1);
        assert_eq!(report.candidates[0].name, "kaf-b");
        assert_eq!(report.candidates[0].profile.name, "kaf-b");
        assert!(report.warnings.iter().any(|w| w.contains("zz")));
        let mut report = kaf_report();
        assert!(select(&mut report, &["zz".into()], None).is_err());
    }

    #[test]
    fn use_picks_the_current_or_the_only_profile() {
        let report = kaf_report();
        assert_eq!(
            active_choice(&report.candidates, &[0, 1, 2]).as_deref(),
            Some("b")
        );
        assert_eq!(
            active_choice(&report.candidates, &[2]).as_deref(),
            Some("c")
        );
        assert_eq!(active_choice(&report.candidates, &[0, 2]), None);
    }

    #[test]
    fn only_the_untouched_builtin_profile_may_be_replaced_silently() {
        let store = ProfileStore::default();
        assert!(is_builtin_default(&store.profiles["local"]));
        let mut changed = store.profiles["local"].clone();
        changed.bootstrap_servers = "other:9092".into();
        assert!(!is_builtin_default(&changed));
    }

    #[test]
    fn report_json_never_holds_secrets() {
        let report = kaf_report();
        let statuses = [Status::New, Status::Conflict, Status::Skip];
        let value = report_json(
            ImportSource::Kaf,
            &["kaf".into()],
            &report,
            &statuses,
            true,
            None,
        );
        let text = value.to_string();
        assert!(!text.contains("hunter2"), "{text}");
        assert_eq!(value["profiles"][1]["status"], "conflict");
        assert_eq!(value["profiles"][1]["secrets"], "set");
        assert_eq!(value["profiles"][1]["services"], json!(["Schema Registry"]));
        assert_eq!(
            value["profiles"][2]["missing_secrets"],
            json!(["SASL password"])
        );
        assert_eq!(value["profiles"][0]["secrets"], "none");
        assert_eq!(secrets_cell(&report.candidates[1]), "(set)");
        assert_eq!(
            secrets_cell(&report.candidates[2]),
            "missing: SASL password"
        );
    }
}
