//! `ferrika policy`: create, sign, verify and show the signed company policy.

use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use colored::Colorize;

use crate::cli::{output, GlobalOpts};
use crate::governance::policy::{
    self, policy_dir, read_public_key, EffectivePolicy, ExpiryState, PolicyExpiry, PolicyStatus,
    TrustedKey, KEY_LIST_FILE, POLICY_FILE, PRIVATE_KEY_FILE, PUBLIC_KEY_FILE,
};
use crate::model::policy::{ExpiryRule, PolicyAction, PolicyRules, WatermarkRule};

#[derive(Args, Debug, Clone)]
pub struct PolicyArgs {
    #[command(subcommand)]
    pub command: PolicyCommand,
}

#[derive(Subcommand, Debug, Clone)]
pub enum PolicyCommand {
    /// Create a signing key pair: <out>/policy-signing.pk8 (keep it secret) and <out>/policy.pub
    Keygen {
        /// Directory to write the keys to
        #[arg(long)]
        out: PathBuf,
        /// Overwrite existing key files
        #[arg(long)]
        force: bool,
    },
    /// Sign a policy JSON file into a company.policy
    Sign {
        /// Private key from `policy keygen`
        #[arg(long)]
        key: PathBuf,
        /// Policy JSON (see `ferrika policy example`)
        #[arg(long = "in")]
        input: PathBuf,
        /// Signed policy file to write
        #[arg(long, default_value = POLICY_FILE)]
        out: PathBuf,
    },
    /// Verify a signed policy (defaults to the installed one)
    Verify {
        /// Signed policy file
        file: Option<PathBuf>,
        /// Trusted public key (defaults to policy.pub in the policy directory)
        #[arg(long = "pub")]
        public_key: Option<PathBuf>,
    },
    /// Show the policy this machine enforces
    Show,
    /// Print an example policy JSON to start from
    Example {
        /// Write it to this file (UTF-8) instead of stdout
        #[arg(long)]
        out: Option<PathBuf>,
        /// Include example mask_rules (format 3: needs a Ferrika build that reads it)
        #[arg(long)]
        mask_rules: bool,
    },
    /// Try a policy's mask_rules on sample records before signing it
    Preview(crate::cli::policy_preview::PreviewArgs),
}

const EXAMPLE: &str = r#"{
  "issuer": "보안팀",
  "issued_at": "2026-11-02",
  "rules": {
    "read_only": ["prod-*"],
    "forbid": ["topics.delete", "topics.purge", "offsets.reset", "acl.change"],
    "masking": "enforced",
    "unmask": "with_reason",
    "audit": "required"
  }
}
"#;

/// [`EXAMPLE`] with custom masking rules (format 3).
const EXAMPLE_MASK_RULES: &str = r#"{
  "issuer": "보안팀",
  "issued_at": "2026-11-02",
  "rules": {
    "read_only": ["prod-*"],
    "forbid": ["topics.delete", "topics.purge", "offsets.reset", "acl.change"],
    "masking": "enforced",
    "unmask": "with_reason",
    "audit": "required",
    "mask_rules": [
      { "id": "customer-email", "field": "$.customer.email", "action": "email_domain_only",
        "note": "support needs the domain" },
      { "id": "iban", "field": "**.iban", "action": { "keep_last": 4 } },
      { "id": "card-header", "field": "header:x-card-number", "action": { "replace": "[CARD]" } },
      { "id": "order-ref", "pattern": "ORD-[0-9]{6}", "action": "mask" },
      { "id": "internal-notes", "field": "$.internal_notes", "action": "remove" },
      { "id": "public-contact", "field": "$.support.email", "action": "keep",
        "note": "the public support address, not personal data" }
    ]
  }
}
"#;

pub fn run(args: PolicyArgs, global: &GlobalOpts) -> anyhow::Result<()> {
    match args.command {
        PolicyCommand::Keygen { out, force } => keygen(&out, force, global.wants_json(false)),
        PolicyCommand::Sign { key, input, out } => {
            sign(&key, &input, &out, global.wants_json(false))
        }
        PolicyCommand::Verify { file, public_key } => verify(file, public_key, global),
        PolicyCommand::Show => {
            show(policy::current(), global);
            Ok(())
        }
        PolicyCommand::Preview(args) => crate::cli::policy_preview::run(args, global),
        PolicyCommand::Example {
            out: None,
            mask_rules,
        } => {
            print!("{}", example(mask_rules));
            Ok(())
        }
        // A file, because Windows PowerShell 5 re-encodes piped output.
        PolicyCommand::Example {
            out: Some(path),
            mask_rules,
        } => {
            std::fs::write(&path, example(mask_rules))?;
            if global.wants_json(false) {
                output::print_json(&serde_json::json!({ "written": path }))?;
            } else {
                println!("{} {}", "✔ Wrote".green().bold(), path.display());
            }
            Ok(())
        }
    }
}

fn example(mask_rules: bool) -> &'static str {
    if mask_rules {
        EXAMPLE_MASK_RULES
    } else {
        EXAMPLE
    }
}

/// What `policy keygen --format json` prints: the key id and the two
/// file paths, never the private key itself.
fn keygen_json(key_id: &str, private_path: &Path, public_path: &Path) -> serde_json::Value {
    serde_json::json!({
        "key_id": key_id,
        "private_key_file": private_path,
        "public_key_file": public_path,
        "policy_dir": policy_dir(),
    })
}

fn keygen(out: &Path, force: bool, json: bool) -> anyhow::Result<()> {
    let private_path = out.join(PRIVATE_KEY_FILE);
    let public_path = out.join(PUBLIC_KEY_FILE);
    // `symlink_metadata`: a dangling symlink is something there too.
    let taken = |p: &Path| std::fs::symlink_metadata(p).is_ok();
    if !force && (taken(&private_path) || taken(&public_path)) {
        anyhow::bail!(
            "{} or {} already exists (use --force to replace them)",
            private_path.display(),
            public_path.display()
        );
    }
    std::fs::create_dir_all(out)?;
    let (private, public) = policy::generate_keypair()?;
    write_key_file(&private_path, &private, true, force)?;
    write_key_file(
        &public_path,
        (policy::to_hex(&public) + "\n").as_bytes(),
        false,
        force,
    )?;
    if json {
        output::print_json(&keygen_json(
            &policy::key_id(&public),
            &private_path,
            &public_path,
        ))?;
        return Ok(());
    }
    println!(
        "{} key {}",
        "✔ Created signing".green().bold(),
        policy::key_id(&public).cyan()
    );
    println!(
        "  private: {}  {}",
        private_path.display(),
        "(keep secret; only the security team signs)".yellow()
    );
    println!(
        "  public:  {}  (install next to company.policy in {})",
        public_path.display(),
        policy_dir().display()
    );
    println!(
        "  {}",
        format!(
            "Rotating keys? Add the new key as a line of {KEY_LIST_FILE} instead (see docs/POLICY.md)."
        )
        .bright_black()
    );
    Ok(())
}

/// Creates `path` holding `bytes`. A private key is born with mode 0600 on
/// unix (never world-readable, not even briefly). An existing file is only
/// replaced with `force`, through a new file renamed over it; a symlink is
/// refused either way, so a link cannot redirect the key elsewhere.
fn write_key_file(path: &Path, bytes: &[u8], private: bool, force: bool) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind, Write};
    let replace = match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "{} is a symbolic link; refusing to write through it",
                    path.display()
                ),
            ));
        }
        Ok(_) if !force => {
            return Err(Error::new(
                ErrorKind::AlreadyExists,
                format!("{} already exists", path.display()),
            ));
        }
        Ok(_) => true,
        Err(e) if e.kind() == ErrorKind::NotFound => false,
        Err(e) => return Err(e),
    };
    // `create_new` (O_EXCL) never follows a symlink planted in the meantime.
    let write_new = |target: &Path| -> std::io::Result<()> {
        let mut file = open_new(target, private)?;
        file.write_all(bytes)?;
        file.sync_all()
    };
    if !replace {
        return write_new(path);
    }
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let temp = path.with_file_name(format!(".{name}.tmp{}", std::process::id()));
    let _ = std::fs::remove_file(&temp);
    let result = write_new(&temp).and_then(|()| std::fs::rename(&temp, path));
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

#[cfg(unix)]
fn open_new(path: &Path, private: bool) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(if private { 0o600 } else { 0o644 })
        .open(path)
}

#[cfg(not(unix))]
fn open_new(path: &Path, _private: bool) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

fn sign(key: &Path, input: &Path, out: &Path, json: bool) -> anyhow::Result<()> {
    let pkcs8 =
        std::fs::read(key).map_err(|e| anyhow::anyhow!("could not read {}: {e}", key.display()))?;
    let payload = std::fs::read_to_string(input)
        .map_err(|e| anyhow::anyhow!("could not read {}: {e}", input.display()))?;
    let payload = payload.trim_start_matches('\u{feff}').trim();
    let signed = policy::sign(&pkcs8, payload)?;
    let parsed = policy::parse_payload(payload)?;
    std::fs::write(out, serde_json::to_string_pretty(&signed)? + "\n")?;
    if json {
        output::print_json(&serde_json::json!({
            "written": out,
            "issuer": parsed.issuer,
            "key_id": signed.key_id,
            "format": signed.format,
            "expires_at": parsed.expires_at,
        }))?;
        return Ok(());
    }
    println!(
        "{} {} (issuer {}, key {}, format {})",
        "✔ Signed".green().bold(),
        out.display(),
        if parsed.issuer.is_empty() {
            "-"
        } else {
            &parsed.issuer
        },
        signed.key_id.cyan(),
        signed.format
    );
    if let Ok(Some(expiry)) = policy::parse_expiry(&parsed) {
        println!("  {}", expiry_line(&expiry, jiff::Timestamp::now()));
    }
    Ok(())
}

fn verify(
    file: Option<PathBuf>,
    public_key: Option<PathBuf>,
    global: &GlobalOpts,
) -> anyhow::Result<()> {
    let dir = policy_dir();
    let file = file.unwrap_or_else(|| dir.join(POLICY_FILE));
    // `--pub` checks against that one key; by default against every key the
    // policy directory trusts (policy.pub and policy.keys).
    let keys = match public_key {
        Some(path) => read_public_key(&path).map(|key| {
            vec![TrustedKey {
                key_id: policy::key_id(&key),
                public_key: key,
                label: String::new(),
                file: path.display().to_string(),
            }]
        }),
        None => policy::trusted_keys(&dir).and_then(|keys| {
            if keys.is_empty() {
                Err(policy::PolicyError::Missing(
                    dir.join(PUBLIC_KEY_FILE).display().to_string(),
                ))
            } else {
                Ok(keys)
            }
        }),
    };
    let result = keys.and_then(|keys| {
        let text = std::fs::read_to_string(&file).map_err(|source| policy::PolicyError::Read {
            path: file.display().to_string(),
            source,
        })?;
        policy::verify_with(text.trim_start_matches('\u{feff}'), &keys)
    });
    if global.wants_json(false) {
        let value = match &result {
            Ok((payload, key_id)) => serde_json::json!({
                "valid": true, "file": file, "format": payload.format(), "key_id": key_id,
                "issuer": payload.issuer, "issued_at": payload.issued_at,
                "expires_at": payload.expires_at,
                "on_expiry": payload.expires_at.as_ref().map(|_| payload.on_expiry.unwrap_or_default()),
                "rules": payload.rules,
            }),
            Err(e) => serde_json::json!({ "valid": false, "file": file, "error": e.to_string() }),
        };
        output::print_json(&value)?;
    }
    match result {
        Ok((payload, key_id)) => {
            if !global.wants_json(false) {
                println!(
                    "{} {} — signed by key {} (issuer {}, issued {})",
                    "✔ Signature valid:".green().bold(),
                    file.display(),
                    key_id.cyan(),
                    payload.issuer,
                    payload.issued_at
                );
                if let Ok(Some(expiry)) = policy::parse_expiry(&payload) {
                    println!("  {}", expiry_line(&expiry, jiff::Timestamp::now()));
                }
            }
            Ok(())
        }
        Err(e) => anyhow::bail!("Policy {} is NOT valid: {e}", file.display()),
    }
}

/// `expires 2027-06-30T23:59:59+09:00 (on expiry: warn)`, with how it stands
/// at `now` once it is due.
fn expiry_line(expiry: &PolicyExpiry, now: jiff::Timestamp) -> String {
    let rule = match expiry.on_expiry {
        ExpiryRule::Warn => "warn",
        ExpiryRule::Strictest => "strictest",
    };
    let state = match expiry.state_at(now) {
        ExpiryState::Current => String::new(),
        ExpiryState::ExpiresSoon { days_left: 1 } => " · expires in 1 day".to_string(),
        ExpiryState::ExpiresSoon { days_left } => format!(" · expires in {days_left} days"),
        ExpiryState::ExpiredWarn => " · EXPIRED, rules still apply".to_string(),
        ExpiryState::ExpiredStrictest => " · EXPIRED, strictest mode".to_string(),
    };
    format!(
        "expires:           {} (on expiry: {rule}){state}",
        expiry.text
    )
}

/// `trusted keys:      <id> (policy.pub) · signed this policy`, then one
/// aligned line per further key.
fn trusted_key_lines(keys: &[TrustedKey], signer: Option<&str>) -> Vec<String> {
    if keys.is_empty() {
        return vec!["trusted keys:      -".to_string()];
    }
    keys.iter()
        .enumerate()
        .map(|(i, key)| {
            let head = if i == 0 {
                "trusted keys:     "
            } else {
                "                  "
            };
            let source = if key.label.is_empty() {
                key.file.clone()
            } else {
                format!("{}: {}", key.file, key.label)
            };
            let signed = if signer == Some(key.key_id.as_str()) {
                " · signed this policy"
            } else {
                ""
            };
            format!("{head} {} ({source}){signed}", key.key_id)
        })
        .collect()
}

/// The read-only rules for `policy show`. `read-only brokers` only when the
/// policy has that (format 2) rule, so format 1 output is unchanged.
fn read_only_lines(rules: &PolicyRules) -> Vec<String> {
    let list = |items: &[String]| {
        if items.is_empty() {
            "-".to_string()
        } else {
            items.join(", ")
        }
    };
    let mut lines = vec![format!("read-only targets: {}", list(&rules.read_only))];
    if !rules.read_only_brokers.is_empty() {
        lines.push(format!(
            "read-only brokers: {} (broker addresses only)",
            list(&rules.read_only_brokers)
        ));
    }
    lines
}

/// The export and watermark rules for `policy show`, always listed (their
/// defaults say what is not enforced).
fn export_lines(rules: &PolicyRules) -> Vec<String> {
    let name = |v: serde_json::Value| v.as_str().unwrap_or_default().to_string();
    let mut export = format!(
        "record export:     {}",
        name(serde_json::json!(rules.export))
    );
    if !rules.export.is_allowed() && !rules.export_clusters.is_empty() {
        export.push_str(&format!(" on brokers {}", rules.export_clusters.join(", ")));
    }
    let mut watermark = format!(
        "watermark:         {}",
        name(serde_json::json!(rules.watermark))
    );
    if let (WatermarkRule::On, Some(text)) = (rules.watermark, &rules.watermark_text) {
        watermark.push_str(&format!(" (\"{text}\")"));
    }
    let capture = format!(
        "screen capture:    {}",
        name(serde_json::json!(rules.screen_capture))
    );
    let mcp = format!(
        "AI (MCP) writes:   {}",
        name(serde_json::json!(rules.mcp_write))
    );
    vec![export, watermark, capture, mcp]
}

/// The environment rules for `policy show`: one line per environment,
/// highest tier first, then the default environment and `copy_down`. Empty
/// when the policy has no environments, so other output is unchanged.
fn environment_lines(rules: &PolicyRules) -> Vec<String> {
    if rules.environments.is_empty() {
        return Vec::new();
    }
    let mut envs: Vec<_> = rules.environments.iter().collect();
    envs.sort_by(|a, b| b.1.tier.cmp(&a.1.tier).then_with(|| a.0.cmp(b.0)));
    let mut lines: Vec<String> = envs
        .into_iter()
        .enumerate()
        .map(|(i, (name, env))| {
            let head = if i == 0 {
                "environments:     "
            } else {
                "                  "
            };
            let mut parts = Vec::new();
            if !env.profiles.is_empty() {
                parts.push(format!("profiles {}", env.profiles.join(", ")));
            }
            if !env.brokers.is_empty() {
                parts.push(format!("brokers {}", env.brokers.join(", ")));
            }
            if env.read_only {
                parts.push("read-only".to_string());
            }
            if !env.forbid.is_empty() {
                parts.push(format!("forbids {}", env.forbid.join(", ")));
            }
            let detail = if parts.is_empty() {
                String::new()
            } else {
                format!(": {}", parts.join("; "))
            };
            format!("{head} {name} (tier {}){detail}", env.tier)
        })
        .collect();
    lines.push(format!(
        "default env:       {}",
        rules.default_environment.as_deref().unwrap_or("- (none)")
    ));
    lines.push(format!("copy down:         {}", rules.copy_down.id()));
    lines
}

/// The custom masking rules for `policy show`, one line each in policy
/// order. Empty without them, so other output is unchanged.
fn mask_rule_lines(rules: &PolicyRules) -> Vec<String> {
    rules
        .mask_rules
        .iter()
        .enumerate()
        .map(|(i, rule)| {
            let head = if i == 0 {
                "mask rules:       "
            } else {
                "                  "
            };
            let mut target = Vec::new();
            if let Some(field) = &rule.field {
                target.push(field.clone());
            }
            if let Some(pattern) = &rule.pattern {
                target.push(format!("/{pattern}/"));
            }
            let note = rule
                .note
                .as_deref()
                .map(|n| format!(" ({n})"))
                .unwrap_or_default();
            format!(
                "{head} {}: {} → {}{note}",
                rule.id,
                target.join(" "),
                rule.action.describe()
            )
        })
        .collect()
}

/// `rules` for `-f json policy show`: as signed, plus `export`,
/// `export_clusters`, `watermark` and `copy_down` even at their defaults,
/// which the payload leaves out.
fn rules_json(rules: &PolicyRules) -> serde_json::Value {
    let mut value = serde_json::json!(rules);
    if let Some(map) = value.as_object_mut() {
        map.entry("export")
            .or_insert_with(|| serde_json::json!(rules.export));
        map.entry("export_clusters")
            .or_insert_with(|| serde_json::json!(rules.export_clusters));
        map.entry("watermark")
            .or_insert_with(|| serde_json::json!(rules.watermark));
        map.entry("screen_capture")
            .or_insert_with(|| serde_json::json!(rules.screen_capture));
        map.entry("mcp_write")
            .or_insert_with(|| serde_json::json!(rules.mcp_write));
        map.entry("copy_down")
            .or_insert_with(|| serde_json::json!(rules.copy_down));
        map.entry("mask_rules")
            .or_insert_with(|| serde_json::json!(rules.mask_rules));
    }
    value
}

fn show(policy: &EffectivePolicy, global: &GlobalOpts) {
    let now = jiff::Timestamp::now();
    // Anyone who can write here can at least force strictest mode.
    let dir_warnings = policy::dir_write_warnings(&policy.dir);
    if global.wants_json(false) {
        let (status, issuer, key_id, error) = match &policy.status {
            PolicyStatus::Absent => ("absent", None, None, None),
            PolicyStatus::Verified { issuer, key_id } => {
                ("verified", Some(issuer), Some(key_id), None)
            }
            PolicyStatus::Invalid { reason } => ("invalid", None, None, Some(reason)),
        };
        let expiry_state = match policy.expiry_state_at(now) {
            ExpiryState::Current => "current",
            ExpiryState::ExpiresSoon { .. } => "expires_soon",
            ExpiryState::ExpiredWarn => "expired",
            ExpiryState::ExpiredStrictest => "expired_strictest",
        };
        // `rules` are the ones in force now (the strictest once an expired
        // policy says so).
        let value = serde_json::json!({
            "status": status, "dir": policy.dir, "issuer": issuer, "key_id": key_id,
            "issued_at": policy.issued_at, "error": error,
            "dir_warnings": dir_warnings,
            "expires_at": policy.expiry.as_ref().map(|e| &e.text),
            "on_expiry": policy.expiry.as_ref().map(|e| e.on_expiry),
            "expiry": policy.expiry.as_ref().map(|_| expiry_state),
            "strictest": policy.is_strictest_at(now),
            "rules": rules_json(&policy.rules_at(now)),
            "trusted_keys": policy.trusted_keys.iter().map(|k| serde_json::json!({
                "key_id": k.key_id, "file": k.file, "label": k.label,
            })).collect::<Vec<_>>(),
        });
        if let Err(e) = output::print_json(&value) {
            crate::cli::exit_with_error(&e);
        }
        return;
    }
    println!("Policy directory: {}", policy.dir.display());
    for line in dir_warning_lines(&dir_warnings) {
        println!("{}", line.yellow());
    }
    match &policy.status {
        PolicyStatus::Absent => {
            println!(
                "{}",
                "No company policy installed: nothing is enforced.".bright_black()
            );
            return;
        }
        PolicyStatus::Verified { issuer, key_id } => println!(
            "{} {} (key {}, issued {})",
            "✔ Company policy active · signature verified:"
                .green()
                .bold(),
            issuer,
            key_id.cyan(),
            policy.issued_at
        ),
        PolicyStatus::Invalid { reason } => {
            println!(
                "{} {}",
                "✖ Policy signature invalid · strictest mode:".red().bold(),
                reason
            );
        }
    }
    if let Some(expiry) = &policy.expiry {
        let line = format!("  {}", expiry_line(expiry, now));
        match policy.expiry_state_at(now) {
            ExpiryState::Current => println!("{line}"),
            ExpiryState::ExpiresSoon { .. } | ExpiryState::ExpiredWarn => {
                println!("{}", line.yellow())
            }
            ExpiryState::ExpiredStrictest => println!("{}", line.red().bold()),
        }
    }
    let signer = match &policy.status {
        PolicyStatus::Verified { key_id, .. } => Some(key_id.as_str()),
        _ => None,
    };
    for line in trusted_key_lines(&policy.trusted_keys, signer) {
        println!("  {line}");
    }
    // The rules in force now: the strictest ones once an expired policy says so.
    let rules = policy.rules_at(now);
    let list = |items: &[String]| {
        if items.is_empty() {
            "-".to_string()
        } else {
            items.join(", ")
        }
    };
    for line in read_only_lines(&rules) {
        println!("  {line}");
    }
    let forbidden: Vec<String> = if rules.forbid.iter().any(|f| f == "*") {
        vec!["* (every change)".to_string()]
    } else {
        rules.forbid.clone()
    };
    println!("  forbidden actions: {}", list(&forbidden));
    let name = |v: serde_json::Value| v.as_str().unwrap_or_default().to_string();
    println!(
        "  PII masking:       {}",
        name(serde_json::json!(rules.masking))
    );
    println!(
        "  unmasking:         {}",
        name(serde_json::json!(rules.unmask))
    );
    println!(
        "  audit:             {}",
        name(serde_json::json!(rules.audit))
    );
    for line in export_lines(&rules) {
        println!("  {line}");
    }
    for line in environment_lines(&rules) {
        println!("  {line}");
    }
    for line in mask_rule_lines(&rules) {
        println!("  {line}");
    }
    if let Some(forward) = &rules.audit_forward {
        let targets: Vec<&str> = [forward.syslog.as_deref(), forward.spool_dir.as_deref()]
            .into_iter()
            .flatten()
            .collect();
        println!(
            "  audit forwarding:  {}{}",
            targets.join(", "),
            if forward.required { " (required)" } else { "" }
        );
    }
    println!(
        "  {}",
        format!(
            "categories: {}",
            PolicyAction::ALL.map(PolicyAction::id).join(", ")
        )
        .bright_black()
    );
}

/// `policy show` lines for [`policy::dir_write_warnings`].
fn dir_warning_lines(warnings: &[String]) -> Vec<String> {
    if warnings.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![
        "warning: the policy directory may be writable by non-administrators; \
         anyone who can change it can at least force strictest mode \
         (re-run the install script in packaging/ to lock it down):"
            .to_string(),
    ];
    lines.extend(warnings.iter().map(|w| format!("  {w}")));
    lines
}

#[cfg(test)]
mod tests {
    #[test]
    fn dir_warnings_are_listed_under_one_heading() {
        assert!(super::dir_warning_lines(&[]).is_empty());
        let lines = super::dir_warning_lines(&["/etc/ferrika: owned by uid 1000, not root".into()]);
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with("warning: the policy directory"));
        assert_eq!(lines[1], "  /etc/ferrika: owned by uid 1000, not root");
    }

    #[test]
    fn keygen_json_names_files_not_keys() {
        let value = super::keygen_json(
            "abcd",
            std::path::Path::new("k/policy-signing.key"),
            std::path::Path::new("k/policy-signing.pub"),
        );
        assert_eq!(value["key_id"], "abcd");
        assert_eq!(value["private_key_file"], "k/policy-signing.key");
        assert_eq!(value["public_key_file"], "k/policy-signing.pub");
    }

    #[cfg(unix)]
    mod key_files {
        use super::super::write_key_file;
        use std::os::unix::fs::{symlink, PermissionsExt};

        fn dir(name: &str) -> std::path::PathBuf {
            let dir = std::env::temp_dir().join(format!(
                "ferrika-keygen-{name}-{}-{}",
                std::process::id(),
                crate::governance::audit::now_ms()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            dir
        }

        fn mode(path: &std::path::Path) -> u32 {
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777
        }

        #[test]
        fn private_key_is_created_0600_and_replaced_only_with_force() {
            let dir = dir("mode");
            let path = dir.join("policy.key");
            write_key_file(&path, b"one", true, false).unwrap();
            assert_eq!(mode(&path), 0o600);
            assert!(write_key_file(&path, b"two", true, false).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), b"one");
            write_key_file(&path, b"three", true, true).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), b"three");
            assert_eq!(mode(&path), 0o600);
            // No temporary file is left behind.
            assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
            let public = dir.join("policy.pub");
            write_key_file(&public, b"ab\n", false, false).unwrap();
            assert_eq!(mode(&public), 0o644);
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn symlinks_are_refused_with_and_without_force() {
            let dir = dir("link");
            let victim = dir.join("victim");
            std::fs::write(&victim, "keep").unwrap();
            let link = dir.join("policy.key");
            symlink(&victim, &link).unwrap();
            for force in [false, true] {
                let err = write_key_file(&link, b"secret", true, force).unwrap_err();
                assert!(err.to_string().contains("symbolic link"), "{err}");
                assert_eq!(std::fs::read(&victim).unwrap(), b"keep");
            }
            // A dangling link is refused too, and nothing is created behind it.
            let dangling = dir.join("dangling.key");
            symlink(dir.join("nowhere"), &dangling).unwrap();
            assert!(write_key_file(&dangling, b"secret", true, true).is_err());
            assert!(!dir.join("nowhere").exists());
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    use super::*;

    fn key(id: &str, file: &str, label: &str) -> TrustedKey {
        TrustedKey {
            key_id: id.into(),
            public_key: Vec::new(),
            label: label.into(),
            file: file.into(),
        }
    }

    #[test]
    fn show_lists_read_only_brokers_only_when_set() {
        let v1 = PolicyRules {
            read_only: vec!["prod-*".into()],
            ..PolicyRules::default()
        };
        assert_eq!(read_only_lines(&v1), vec!["read-only targets: prod-*"]);
        let v2 = PolicyRules {
            read_only_brokers: vec!["*.prod.corp".into(), "10.20.*".into()],
            ..PolicyRules::default()
        };
        assert_eq!(
            read_only_lines(&v2),
            vec![
                "read-only targets: -",
                "read-only brokers: *.prod.corp, 10.20.* (broker addresses only)",
            ]
        );
    }

    #[test]
    fn show_lists_export_and_watermark() {
        let v1 = PolicyRules::default();
        assert_eq!(
            export_lines(&v1),
            vec![
                "record export:     allowed",
                "watermark:         off",
                "screen capture:    allowed",
                "AI (MCP) writes:   allowed"
            ]
        );
        let v2 = PolicyRules {
            export: crate::model::policy::ExportRule::Forbidden,
            export_clusters: vec!["*.prod.corp".into(), "10.20.*".into()],
            watermark: WatermarkRule::On,
            watermark_text: Some("대외비".into()),
            screen_capture: crate::model::policy::ScreenCaptureRule::Blocked,
            ..PolicyRules::default()
        };
        assert_eq!(
            export_lines(&v2),
            vec![
                "record export:     forbidden on brokers *.prod.corp, 10.20.*",
                "watermark:         on (\"대외비\")",
                "screen capture:    blocked",
                "AI (MCP) writes:   allowed",
            ]
        );

        // JSON names the rules even at their defaults.
        let json = rules_json(&v1);
        assert_eq!(json["export"], "allowed");
        assert_eq!(json["export_clusters"], serde_json::json!([]));
        assert_eq!(json["watermark"], "off");
        assert_eq!(json["screen_capture"], "allowed");
        let json = rules_json(&v2);
        assert_eq!(json["screen_capture"], "blocked");
        assert_eq!(json["export"], "forbidden");
        assert_eq!(json["watermark_text"], "대외비");
    }

    #[test]
    fn show_lists_environments_only_when_set() {
        use crate::model::policy::CopyDownRule;
        assert!(environment_lines(&PolicyRules::default()).is_empty());
        let mut rules = crate::governance::test_policy::environments(CopyDownRule::Masked).rules;
        rules.default_environment = Some("dev".into());
        assert_eq!(
            environment_lines(&rules),
            vec![
                "environments:      prod (tier 3): profiles prod-*; brokers *.prod.corp; forbids topics.delete",
                "                   staging (tier 2): brokers *.staging.corp; read-only",
                "                   dev (tier 1): profiles dev*; brokers localhost",
                "default env:       dev",
                "copy down:         masked",
            ]
        );
        assert_eq!(rules_json(&PolicyRules::default())["copy_down"], "allow");
        let json = rules_json(&rules);
        assert_eq!(json["copy_down"], "masked");
        assert_eq!(json["environments"]["staging"]["read_only"], true);
    }

    #[test]
    fn the_mask_rules_example_is_format_3_and_valid() {
        let payload = policy::parse_payload(example(true)).unwrap();
        assert_eq!(payload.format(), crate::model::policy::POLICY_FORMAT_V3);
        assert_eq!(payload.rules.mask_rules.len(), 6);
        let lines = mask_rule_lines(&payload.rules);
        assert_eq!(
            lines[0],
            "mask rules:        customer-email: $.customer.email → email_domain_only (support needs the domain)"
        );
        assert_eq!(lines[1], "                   iban: **.iban → keep_last 4");
        assert_eq!(
            lines[3],
            "                   order-ref: /ORD-[0-9]{6}/ → mask"
        );
        assert!(mask_rule_lines(&PolicyRules::default()).is_empty());
        assert_eq!(
            rules_json(&PolicyRules::default())["mask_rules"],
            serde_json::json!([])
        );
        assert_eq!(
            rules_json(&payload.rules)["mask_rules"][1]["action"],
            serde_json::json!({"keep_last": 4})
        );
    }

    #[test]
    fn example_stays_format_1_for_older_builds() {
        let payload = policy::parse_payload(example(false)).unwrap();
        assert!(payload.rules.read_only_brokers.is_empty());
        assert_ne!(payload.format(), crate::model::policy::POLICY_FORMAT_V2);
        assert!(payload.rules.unknown_forbid_entries().is_empty());
    }

    #[test]
    fn show_lists_trusted_keys_and_the_signer() {
        let keys = [
            key("1111", "policy.pub", ""),
            key("2222", "policy.keys", "2027 key"),
        ];
        assert_eq!(
            trusted_key_lines(&keys, Some("2222")),
            vec![
                "trusted keys:      1111 (policy.pub)".to_string(),
                "                   2222 (policy.keys: 2027 key) · signed this policy".to_string(),
            ]
        );
        assert_eq!(
            trusted_key_lines(&[], None),
            vec!["trusted keys:      -".to_string()]
        );
    }
}
