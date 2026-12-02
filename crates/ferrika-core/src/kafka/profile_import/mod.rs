//! Connection profiles from other Kafka tools' configuration files.
//!
//! Each source format has its own parser that turns the file into profile
//! *candidates*: a [`ClusterProfile`], the settings that could not be taken
//! over ([`ProfileCandidate::warnings`]) and the secrets the file did not
//! hold ([`ProfileCandidate::missing_secrets`]). Nothing is saved here; the
//! caller shows the candidates and stores the ones the user picks through
//! [`crate::kafka::profile::ProfileStore`], which puts secrets into the OS
//! credential store.
//!
//! Most formats carry a Java client properties map somewhere, so every
//! parser ends in [`ClusterProfile::from_property_map`].
//!
//! Sources: Java `.properties` files (also pasted text), kcat/kafkacat
//! configuration, kaf (`~/.kaf/config`), Kafka-King
//! (`~/.kafka-king/config.yaml`), AKHQ (`application.yml`) and Kafbat UI
//! (`application.yml`, or its `KAFKA_CLUSTERS_<n>_*` environment variables).

mod akhq;
mod common;
mod kaf;
mod kafbat;
mod kafka_king;
mod properties;
mod yaml;

use std::io::Read;
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::error::{KafkaError, KafkaResult};
use crate::kafka::profile::ClusterProfile;

/// Largest configuration file (or pasted text) an import reads: 1 MiB.
pub const MAX_INPUT_BYTES: u64 = 1024 * 1024;

/// A tool whose connection settings can be imported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ImportSource {
    /// Java client `.properties` (also librdkafka keys), one profile per file.
    Properties,
    /// kcat / kafkacat configuration (librdkafka properties).
    Kcat,
    /// kaf `~/.kaf/config`.
    Kaf,
    /// Kafka-King `~/.kafka-king/config.yaml` or a connection export.
    KafkaKing,
    /// AKHQ `application.yml` (`akhq.connections`).
    Akhq,
    /// Kafbat UI `application.yml` (`kafka.clusters`) or
    /// `KAFKA_CLUSTERS_<n>_*` environment variables.
    Kafbat,
}

impl ImportSource {
    /// Every source, in the order the help lists them.
    pub const ALL: [ImportSource; 6] = [
        ImportSource::Properties,
        ImportSource::Kcat,
        ImportSource::Kaf,
        ImportSource::KafkaKing,
        ImportSource::Akhq,
        ImportSource::Kafbat,
    ];

    /// The name used on the command line (`kafka-king`).
    pub fn name(self) -> &'static str {
        match self {
            ImportSource::Properties => "properties",
            ImportSource::Kcat => "kcat",
            ImportSource::Kaf => "kaf",
            ImportSource::KafkaKing => "kafka-king",
            ImportSource::Akhq => "akhq",
            ImportSource::Kafbat => "kafbat",
        }
    }

    /// Parses a source name (`kafkacat` is accepted for kcat,
    /// `kafka-ui` for Kafbat UI).
    pub fn parse(text: &str) -> Option<Self> {
        let key = text.trim().to_ascii_lowercase().replace('_', "-");
        Some(match key.as_str() {
            "properties" | "java" => ImportSource::Properties,
            "kcat" | "kafkacat" => ImportSource::Kcat,
            "kaf" => ImportSource::Kaf,
            "kafka-king" | "kafkaking" => ImportSource::KafkaKing,
            "akhq" => ImportSource::Akhq,
            "kafbat" | "kafbat-ui" | "kafka-ui" => ImportSource::Kafbat,
            _ => return None,
        })
    }

    /// Whether one import may read several files of this source at once.
    pub fn takes_several_files(self) -> bool {
        self == ImportSource::Properties
    }

    /// Where the tool keeps its configuration on this machine, most likely
    /// first. Empty for sources without a per-user file (Java properties,
    /// AKHQ and Kafbat UI are configured where they are deployed).
    pub fn default_locations(self) -> Vec<PathBuf> {
        let kcat_config = std::env::var_os("KCAT_CONFIG").filter(|v| !v.is_empty());
        default_locations(self, home_dir(), kcat_config)
    }
}

/// The user's home folder: `USERPROFILE` on Windows (then `HOME`), `HOME`
/// elsewhere.
fn home_dir() -> Option<PathBuf> {
    let env = |key: &str| std::env::var_os(key).filter(|v| !v.is_empty());
    #[cfg(windows)]
    let home = env("USERPROFILE").or_else(|| env("HOME"));
    #[cfg(not(windows))]
    let home = env("HOME");
    home.map(PathBuf::from)
}

/// A source path with a leading `~` (`~`, `~/...`, `~\...`) under the
/// user's home folder. Unix shells expand it themselves, but PowerShell,
/// cmd.exe and quoted arguments pass it on as it is.
pub fn expand_home(path: &str) -> PathBuf {
    expand_home_in(path, home_dir())
}

fn expand_home_in(path: &str, home: Option<PathBuf>) -> PathBuf {
    let rest = if path == "~" {
        Some("")
    } else {
        path.strip_prefix("~/").or_else(|| path.strip_prefix("~\\"))
    };
    match (rest, home) {
        (Some(""), Some(home)) => home,
        (Some(rest), Some(home)) => home.join(rest),
        _ => PathBuf::from(path),
    }
}

fn default_locations(
    source: ImportSource,
    home: Option<PathBuf>,
    kcat_config: Option<std::ffi::OsString>,
) -> Vec<PathBuf> {
    let mut out = Vec::new();
    match source {
        ImportSource::Kcat => {
            if let Some(path) = kcat_config {
                out.push(PathBuf::from(path));
            }
            if let Some(home) = &home {
                out.push(home.join(".config").join("kcat.conf"));
                out.push(home.join(".config").join("kafkacat.conf"));
            }
        }
        ImportSource::Kaf => {
            if let Some(home) = &home {
                out.push(home.join(".kaf").join("config"));
            }
        }
        ImportSource::KafkaKing => {
            if let Some(home) = &home {
                out.push(home.join(".kafka-king").join("config.yaml"));
            }
        }
        ImportSource::Properties | ImportSource::Akhq | ImportSource::Kafbat => {}
    }
    out
}

impl std::fmt::Display for ImportSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// One profile an import would create.
#[derive(Debug, Clone)]
pub struct ProfileCandidate {
    /// The name the profile gets: the source's name made safe, unique
    /// within the import.
    pub name: String,
    /// The connection's name in the source file.
    pub source_name: String,
    /// The profile, secrets included; never print it with `Display`-like
    /// output of its secret fields.
    pub profile: ClusterProfile,
    /// Settings that were not taken over or need a look.
    pub warnings: Vec<String>,
    /// Secrets the source did not hold (empty, masked or `${VAR}`): what to
    /// enter after the import.
    pub missing_secrets: Vec<String>,
    /// The source marks this connection as its current one (kaf
    /// `current-cluster`).
    pub active_in_source: bool,
}

impl ProfileCandidate {
    /// Whether the profile carries any secret (password, client secret,
    /// password in a REST URL).
    pub fn has_secrets(&self) -> bool {
        let p = &self.profile;
        let url_secret = |url: &Option<String>| {
            url.as_deref()
                .and_then(crate::kafka::profile::url_credentials)
                .is_some_and(|(_, password)| !password.is_empty())
        };
        p.sasl_password.is_some()
            || p.ssl_key_password.is_some()
            || p.oauth_client_secret.is_some()
            || url_secret(&p.schema_registry_url)
            || url_secret(&p.connect_url)
            || url_secret(&p.ksql_url)
    }
}

/// A connection in the source that could not become a profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SkippedEntry {
    /// Its name in the source.
    pub name: String,
    /// Why (never contains secret values).
    pub reason: String,
}

/// What a source file holds.
#[derive(Debug, Clone, Default)]
pub struct ImportReport {
    /// Profiles that can be created.
    pub candidates: Vec<ProfileCandidate>,
    /// Connections that could not be read; the others still are.
    pub skipped: Vec<SkippedEntry>,
    /// Notes about the file as a whole.
    pub warnings: Vec<String>,
}

impl ImportReport {
    /// Appends `other`, renaming its candidates where names repeat.
    pub fn merge(&mut self, other: ImportReport) {
        self.candidates.extend(other.candidates);
        self.skipped.extend(other.skipped);
        self.warnings.extend(other.warnings);
        dedupe_names(&mut self.candidates);
    }
}

/// Looks up an environment variable for `${VAR}` placeholders.
pub type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// How to read a source.
#[derive(Default, Clone, Copy)]
pub struct ImportOptions<'a> {
    /// Resolves `${VAR}` / `${VAR:default}` placeholders (AKHQ, Kafbat UI
    /// and Spring/Micronaut style). `None` leaves them as they are: a
    /// secret given that way counts as missing.
    pub env: Option<EnvLookup<'a>>,
}

impl std::fmt::Debug for ImportOptions<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImportOptions")
            .field("expand_env", &self.env.is_some())
            .finish()
    }
}

/// Parses one source file (or pasted text). `origin` names it: the file
/// path, or `-` for standard input. It goes into the profile descriptions
/// and, for `.properties` and kcat files, into the profile name.
pub fn parse(
    source: ImportSource,
    text: &str,
    origin: &str,
    options: &ImportOptions<'_>,
) -> KafkaResult<ImportReport> {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let ctx = common::Context::new(source, origin, options);
    let mut report = match source {
        ImportSource::Properties | ImportSource::Kcat => properties::parse(text, &ctx),
        ImportSource::Kaf => kaf::parse(text, &ctx)?,
        ImportSource::KafkaKing => kafka_king::parse(text, &ctx)?,
        ImportSource::Akhq => akhq::parse(text, &ctx)?,
        ImportSource::Kafbat => kafbat::parse(text, &ctx)?,
    };
    dedupe_names(&mut report.candidates);
    Ok(report)
}

/// Reads a source file, refusing files over [`MAX_INPUT_BYTES`].
pub fn read_file(path: &Path) -> KafkaResult<String> {
    let file = std::fs::File::open(path)
        .map_err(|e| KafkaError::config(format!("Cannot read '{}': {e}", path.display())))?;
    read_limited(file, &path.display().to_string())
}

/// Reads at most [`MAX_INPUT_BYTES`] of UTF-8 text from `reader` (standard
/// input for pasted text); more is an error, not a cut.
pub fn read_limited(reader: impl Read, what: &str) -> KafkaResult<String> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_INPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| KafkaError::config(format!("Cannot read '{what}': {e}")))?;
    if bytes.len() as u64 > MAX_INPUT_BYTES {
        return Err(KafkaError::config(format!(
            "'{what}' is larger than {} KiB; is it the right file?",
            MAX_INPUT_BYTES / 1024
        )));
    }
    String::from_utf8(bytes).map_err(|_| KafkaError::config(format!("'{what}' is not UTF-8 text")))
}

/// Makes a source's connection name usable as a profile name: letters,
/// digits, `.`, `_` and `-`; other characters become `-`.
pub fn normalize_name(raw: &str) -> String {
    let mut out = String::new();
    for c in raw.trim().chars() {
        if c.is_alphanumeric() || matches!(c, '.' | '_' | '-') {
            out.push(c);
        } else if !out.ends_with('-') {
            out.push('-');
        }
    }
    let out = out.trim_matches('-').to_string();
    if out.is_empty() {
        "imported".to_string()
    } else {
        out
    }
}

/// Gives repeated names a `-2`, `-3`, ... suffix (first one wins).
pub fn dedupe_names(candidates: &mut [ProfileCandidate]) {
    let mut seen = std::collections::BTreeSet::new();
    for candidate in candidates.iter_mut() {
        if seen.insert(candidate.name.clone()) {
            continue;
        }
        let base = candidate.name.clone();
        let mut n = 2;
        let renamed = loop {
            let name = format!("{base}-{n}");
            if !seen.contains(&name) {
                break name;
            }
            n += 1;
        };
        candidate.warnings.push(format!(
            "Renamed to '{renamed}': '{base}' appears more than once"
        ));
        candidate.name = renamed.clone();
        candidate.profile.name = renamed.clone();
        seen.insert(renamed);
    }
}

/// Keeps the `--only` connections and puts `--prefix` in front of the
/// names. `--only` matches the name in the source or the profile name.
pub fn select(
    report: &mut ImportReport,
    only: &[String],
    prefix: Option<&str>,
) -> Result<(), String> {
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
            return Err(format!(
                "None of the --only names are in the source ({})",
                only.join(", ")
            ));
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
        dedupe_names(&mut report.candidates);
    }
    Ok(())
}

/// The profile `--use` activates: the source's current connection when it
/// was imported, else the only one imported.
///
/// # Panics
/// Panics if an index in `importing` is outside `candidates`.
pub fn active_choice(candidates: &[ProfileCandidate], importing: &[usize]) -> Option<String> {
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

#[cfg(test)]
mod tests;

#[cfg(test)]
mod selection_api_tests {
    use super::*;
    #[test]
    fn selects_prefixes_and_chooses_active() {
        let text = "current-cluster: b\nclusters:\n- name: a\n  brokers: [a:9092]\n- name: b\n  brokers: [b:9092]\n";
        let mut report = parse(ImportSource::Kaf, text, "kaf", &ImportOptions::default()).unwrap();
        assert_eq!(
            active_choice(&report.candidates, &[0, 1]).as_deref(),
            Some("b")
        );
        select(&mut report, &["b".into(), "missing".into()], Some("x-")).unwrap();
        assert_eq!(
            active_choice(&report.candidates, &[0]).as_deref(),
            Some("x-b")
        );
        assert_eq!(report.candidates[0].profile.name, "x-b");
        assert_eq!(report.warnings.len(), 1);
        assert!(select(&mut report, &["absent".into()], None).is_err());
    }
}
