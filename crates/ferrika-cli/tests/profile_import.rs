//! `ferrika profile import --from ...` end to end: the real binary against
//! a temporary config directory, secrets kept in the file
//! (`FERRIKA_SECRET_STORE=file`), so the OS credential store and
//! `~/.ferrika` are never touched.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ferrika-core/src/kafka/profile_import/fixtures")
        .join(name)
}

struct Sandbox {
    dir: PathBuf,
}

impl Sandbox {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "ferrika-import-e2e-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(dir.join("config")).unwrap();
        Self { dir }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_ferrika"))
            .args(args)
            .env("FERRIKA_CONFIG_DIR", self.dir.join("config"))
            .env("FERRIKA_SECRET_STORE", "file")
            .env("HOME", &self.dir)
            .env("USERPROFILE", &self.dir)
            .env("NO_COLOR", "1")
            .env_remove("FERRIKA_CONFIG_PATH")
            .env_remove("FERRIKA_PROFILE")
            .env_remove("KAFKA_BOOTSTRAP_SERVERS")
            .env_remove("KCAT_CONFIG")
            .output()
            .unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "ferrika {args:?} failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn json(&self, args: &[&str]) -> serde_json::Value {
        let text = self.ok(args);
        serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn imports_kaf_and_akhq_profiles() {
    let sandbox = Sandbox::new("kaf-akhq");
    let kaf = fixture("kaf-config.yaml");
    let kaf = kaf.to_str().unwrap();
    let akhq = fixture("akhq-application.yml");
    let akhq = akhq.to_str().unwrap();
    let profiles_file = sandbox.dir.join("config").join("profiles.json");

    // Dry run: a table, secrets shown as "(set)", nothing saved.
    let shown = sandbox.ok(&["profile", "import", "--from", "kaf", kaf, "--dry-run"]);
    assert!(shown.contains("(set)"), "{shown}");
    assert!(
        !shown.contains("app-secret") && !shown.contains("sr-secret"),
        "{shown}"
    );
    assert!(!profiles_file.exists());

    let report = sandbox.json(&["profile", "import", "--from", "kaf", kaf, "--use", "--json"]);
    assert_eq!(report["active"], "prod");
    assert_eq!(report["profiles"].as_array().unwrap().len(), 5);
    assert_eq!(report["skipped"][0]["name"], "broken");
    assert!(!report.to_string().contains("app-secret"));

    // Same names again: refused as a whole unless told what to do.
    let again = sandbox.run(&["profile", "import", "--from", "kaf", kaf]);
    assert!(!again.status.success());
    assert!(String::from_utf8_lossy(&again.stderr).contains("exist already"));
    let skipped = sandbox.json(&[
        "-f",
        "json",
        "profile",
        "import",
        "--from",
        "kaf",
        kaf,
        "--skip-existing",
    ]);
    assert!(skipped["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .all(|p| p["status"] == "skip"));

    let report = sandbox.json(&[
        "profile",
        "import",
        "--from",
        "akhq",
        akhq,
        "--prefix",
        "akhq-",
        "--only",
        "prod,glue",
        "--json",
    ]);
    let names: Vec<&str> = report["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["akhq-prod", "akhq-glue"]);
    assert_eq!(
        report["profiles"][0]["missing_secrets"],
        serde_json::json!([
            "SASL password",
            "SSL truststore password",
            "Schema Registry password (user 'sr-user')"
        ])
    );

    let list = sandbox.json(&["-f", "json", "profile", "list"]);
    let listed: Vec<(&str, bool)> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["name"].as_str().unwrap(),
                p["is_active"].as_bool().unwrap(),
            )
        })
        .collect();
    for name in [
        "local",
        "prod",
        "cloud-oidc",
        "msk",
        "static-token",
        "akhq-prod",
        "akhq-glue",
    ] {
        assert!(listed.iter().any(|(n, _)| *n == name), "{name}: {listed:?}");
    }
    assert!(listed.contains(&("prod", true)));

    let prod = sandbox.json(&["-f", "json", "profile", "show", "prod"]);
    assert_eq!(prod["security_protocol"], "sasl_ssl");
    assert_eq!(prod["sasl_username"], "app");
    assert_eq!(prod["sasl_password"], "********");
    assert_eq!(prod["description"], format!("Imported from kaf ({kaf})"));
    let akhq_prod = sandbox.json(&["-f", "json", "profile", "show", "akhq-prod"]);
    assert_eq!(akhq_prod["sasl_username"], "akhq");
    assert!(akhq_prod.get("sasl_password").is_none());
    assert_eq!(
        akhq_prod["connect_url"],
        "https://connect-user:********@connect-a.prod.example.com"
    );
    assert_eq!(akhq_prod["ksql_url"], "https://ksql.prod.example.com");

    // The secrets went to the profiles file (FERRIKA_SECRET_STORE=file).
    let stored = std::fs::read_to_string(&profiles_file).unwrap();
    assert!(stored.contains("app-secret") && stored.contains("connect-pass"));
}

#[test]
fn default_location_and_the_old_form() {
    let sandbox = Sandbox::new("defaults");
    std::fs::create_dir_all(sandbox.dir.join(".kaf")).unwrap();
    std::fs::copy(
        fixture("kaf-config.yaml"),
        sandbox.dir.join(".kaf").join("config"),
    )
    .unwrap();
    let report = sandbox.json(&[
        "profile", "import", "--from", "kaf", "--only", "local", "--json",
    ]);
    assert_eq!(report["profiles"][0]["name"], "local");
    assert!(report["files"][0].as_str().unwrap().ends_with("config"));

    let missing = sandbox.run(&["profile", "import", "--from", "kafka-king"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("No kafka-king configuration found"));

    let props = fixture("client.properties");
    let out = sandbox.json(&[
        "-f",
        "json",
        "profile",
        "import",
        "staging",
        "-f",
        props.to_str().unwrap(),
    ]);
    assert_eq!(out["profile"], "staging");
    assert_eq!(out["result"], "imported");
    let shown = sandbox.json(&["-f", "json", "profile", "show", "staging"]);
    assert_eq!(shown["sasl_mechanism"], "ScramSha512");
    assert_eq!(shown["sasl_username"], "app");
}
