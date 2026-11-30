use super::*;
use crate::kafka::config::{OAuthMethod, SaslMechanism, SecurityProtocol};

const CLIENT_PROPERTIES: &str = include_str!("fixtures/client.properties");
const KCAT: &str = include_str!("fixtures/kcat.conf");
const KAF: &str = include_str!("fixtures/kaf-config.yaml");
const KAFKA_KING: &str = include_str!("fixtures/kafka-king-config.yaml");
const KAFKA_KING_EXPORT: &str = include_str!("fixtures/kafka-king-export.json");
const AKHQ: &str = include_str!("fixtures/akhq-application.yml");
const KAFBAT: &str = include_str!("fixtures/kafbat-application.yml");
const KAFBAT_ENV: &str = include_str!("fixtures/kafbat.env");
const KAFBAT_COMPOSE: &str = include_str!("fixtures/kafbat-compose.yml");

fn run(source: ImportSource, text: &str, origin: &str) -> ImportReport {
    parse(source, text, origin, &ImportOptions::default()).unwrap()
}

fn find<'r>(report: &'r ImportReport, name: &str) -> &'r ProfileCandidate {
    report
        .candidates
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("no candidate {name}: {:?}", names(report)))
}

fn names(report: &ImportReport) -> Vec<&str> {
    report.candidates.iter().map(|c| c.name.as_str()).collect()
}

fn warned(candidate: &ProfileCandidate, text: &str) -> bool {
    candidate.warnings.iter().any(|w| w.contains(text))
}

#[test]
fn java_properties_file() {
    let report = run(
        ImportSource::Properties,
        CLIENT_PROPERTIES,
        "/etc/kafka/client.properties",
    );
    let c = find(&report, "client");
    let p = &c.profile;
    assert_eq!(
        p.bootstrap_servers,
        "b1.staging.example.com:9093,b2.staging.example.com:9093"
    );
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    // No sasl.mechanism in the file: inferred from the login module.
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::ScramSha512));
    assert!(warned(c, "assumed SCRAM-SHA-512"));
    assert_eq!(p.sasl_username.as_deref(), Some("app"));
    // Escaped quote kept; `truststorepassword` not mistaken for it.
    assert_eq!(p.sasl_password.as_deref(), Some("pa\"ss"));
    // The Java truststore is taken over.
    assert_eq!(
        p.ssl_truststore_location.as_deref(),
        Some("/etc/kafka/truststore.jks")
    );
    assert_eq!(p.ssl_truststore_password.as_deref(), Some("changeit"));
    assert!(!warned(c, "ssl.truststore.location"));
    assert!(warned(c, "host name verification"));
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://sr-key:sr-secret@sr.staging.example.com")
    );
    assert_eq!(
        p.description.as_deref(),
        Some("Imported from properties (/etc/kafka/client.properties)")
    );
    assert!(c.missing_secrets.is_empty());
    assert!(c.has_secrets());
}

#[test]
fn pasted_properties_are_named_pasted() {
    let report = run(
        ImportSource::Properties,
        "bootstrap.servers=b:9092\nsasl.jaas.config=x.PlainLoginModule required username=u;\n",
        "-",
    );
    let c = find(&report, "pasted");
    assert_eq!(c.profile.sasl_mechanism, Some(SaslMechanism::Plain));
    assert_eq!(c.missing_secrets, ["SASL password"]);
    assert_eq!(
        c.profile.description.as_deref(),
        Some("Imported from properties (pasted text)")
    );
}

#[test]
fn properties_without_brokers_are_skipped_not_failed() {
    let report = run(
        ImportSource::Properties,
        "security.protocol=SSL\n",
        "a.properties",
    );
    assert!(report.candidates.is_empty());
    assert_eq!(report.skipped[0].reason, "no bootstrap servers");
    let report = run(ImportSource::Properties, "# nothing\n", "a.properties");
    assert!(report.skipped.is_empty() && !report.warnings.is_empty());
}

#[test]
fn kcat_config() {
    let report = run(ImportSource::Kcat, KCAT, "/home/dev/.config/kcat.conf");
    let c = find(&report, "kcat");
    let p = &c.profile;
    assert_eq!(p.bootstrap_servers, "kafka.dev.example.com:9093");
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::Plain));
    assert_eq!(p.sasl_username.as_deref(), Some("dev-user"));
    assert_eq!(p.sasl_password.as_deref(), Some("dev-password"));
    assert_eq!(p.ssl_ca_location.as_deref(), Some("/home/dev/certs/ca.pem"));
    assert!(c.warnings.is_empty(), "{:?}", c.warnings);
}

#[test]
fn kaf_config() {
    let report = run(ImportSource::Kaf, KAF, "~/.kaf/config");
    assert_eq!(
        names(&report),
        ["local", "prod", "cloud-oidc", "msk", "static-token"]
    );
    assert_eq!(report.skipped.len(), 1);
    assert_eq!(report.skipped[0].name, "broken");

    let local = find(&report, "local");
    assert_eq!(local.profile.security_protocol, SecurityProtocol::Plaintext);
    assert_eq!(
        local.profile.schema_registry_url.as_deref(),
        Some("http://localhost:8081")
    );
    assert!(!local.active_in_source);

    let prod = find(&report, "prod");
    assert!(prod.active_in_source);
    let p = &prod.profile;
    assert_eq!(
        p.bootstrap_servers,
        "b1.prod.example.com:9096,b2.prod.example.com:9096"
    );
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::ScramSha512));
    assert_eq!(p.sasl_password.as_deref(), Some("app-secret"));
    assert_eq!(
        p.ssl_key_location.as_deref(),
        Some("/home/dev/certs/client.key")
    );
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://sr-key:sr-secret@sr.prod.example.com")
    );
    assert!(warned(prod, "TLS.insecure"));

    let oidc = find(&report, "cloud-oidc");
    let p = &oidc.profile;
    // TLS block + SASL without security-protocol.
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::Oauthbearer));
    assert_eq!(p.oauth_method, Some(OAuthMethod::Oidc));
    assert_eq!(p.oauth_client_id.as_deref(), Some("kaf-client"));
    assert_eq!(p.oauth_client_secret.as_deref(), Some("oidc-secret"));
    assert_eq!(
        p.oauth_token_endpoint.as_deref(),
        Some("https://idp.example.com/oauth2/token")
    );
    assert_eq!(p.oauth_scope.as_deref(), Some("kafka profile"));
    assert_eq!(oidc.source_name, "cloud oidc");

    assert!(find(&report, "msk").profile.uses_msk_iam());
    assert!(warned(find(&report, "static-token"), "fixed OAuth token"));
}

#[test]
fn kafka_king_config_with_go_field_names() {
    let report = run(ImportSource::KafkaKing, KAFKA_KING, "config.yaml");
    assert_eq!(names(&report), ["dev", "secure", "kerberized"]);
    let dev = find(&report, "dev");
    let p = &dev.profile;
    assert_eq!(p.security_protocol, SecurityProtocol::SaslPlaintext);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::ScramSha256));
    assert_eq!(p.sasl_username.as_deref(), Some("dev-user"));
    assert_eq!(p.sasl_password.as_deref(), Some("dev-pwd"));
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://sr-user:sr-pass@sr.example.com")
    );
    assert!(warned(dev, "applies to all its connections"));
    assert!(!warned(dev, "Kerberos") && !warned(dev, "SSH"));

    let secure = find(&report, "secure");
    let p = &secure.profile;
    assert_eq!(p.security_protocol, SecurityProtocol::Ssl);
    assert_eq!(
        p.bootstrap_servers,
        "b1.example.com:9093,b2.example.com:9093"
    );
    assert_eq!(p.ssl_ca_location.as_deref(), Some("/certs/ca.pem"));
    assert_eq!(
        p.ssl_certificate_location.as_deref(),
        Some("/certs/client.pem")
    );
    assert!(warned(secure, "skipTLSVerify"));
    assert!(warned(secure, "SSH tunnel through bastion.example.com"));

    assert!(warned(find(&report, "kerberized"), "Kerberos"));
}

#[test]
fn kafka_king_export_with_json_tags() {
    let report = run(ImportSource::KafkaKing, KAFKA_KING_EXPORT, "export.json");
    let c = find(&report, "exported");
    assert_eq!(c.profile.bootstrap_servers, "kafka.example.com:9092");
    assert_eq!(c.profile.sasl_mechanism, Some(SaslMechanism::Plain));
    assert_eq!(c.profile.sasl_username.as_deref(), Some("alice"));
    // Empty password: the profile is made, the password is to be entered.
    assert_eq!(c.profile.sasl_password, None);
    assert_eq!(c.missing_secrets, ["SASL password"]);
}

#[test]
fn akhq_application_yml() {
    let report = run(ImportSource::Akhq, AKHQ, "application.yml");
    assert_eq!(names(&report), ["docker-kafka-server", "prod", "glue"]);
    assert_eq!(report.skipped[0].name, "no-brokers");

    let docker = find(&report, "docker-kafka-server");
    assert!(warned(
        docker,
        "kafka:29092 looks like a container-internal"
    ));
    assert_eq!(
        docker.profile.connect_url.as_deref(),
        Some("http://connect:8083")
    );

    let prod = find(&report, "prod");
    let p = &prod.profile;
    // From the merge key.
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::ScramSha256));
    assert_eq!(p.sasl_username.as_deref(), Some("akhq"));
    // ${KAFKA_PASSWORD} is not expanded: missing, not stored.
    assert_eq!(p.sasl_password, None);
    assert_eq!(
        p.ssl_truststore_location.as_deref(),
        Some("/app/truststore.jks")
    );
    assert_eq!(p.ssl_truststore_password, None);
    assert_eq!(
        prod.missing_secrets,
        [
            "SASL password",
            "SSL truststore password",
            "Schema Registry password (user 'sr-user')"
        ]
    );
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://sr.prod.example.com")
    );
    assert_eq!(
        p.connect_url.as_deref(),
        Some("https://connect-user:connect-pass@connect-a.prod.example.com")
    );
    assert!(warned(prod, "took 'connect-a', left out connect-b"));
    assert_eq!(p.ksql_url.as_deref(), Some("https://ksql.prod.example.com"));
    assert!(!warned(prod, "ssl.truststore.location"));
    assert!(!warned(prod, "container-internal"));
    assert!(!format!("{:?}", prod.warnings).contains("connect-pass"));

    let glue = find(&report, "glue");
    assert!(warned(glue, "type 'glue'"));
    assert!(warned(
        glue,
        "bootstrap_servers holds the placeholder ${GLUE_BOOTSTRAP}"
    ));
    assert_eq!(glue.profile.schema_registry_url, None);
}

#[test]
fn akhq_placeholders_expand_when_asked() {
    let env = |name: &str| match name {
        "KAFKA_PASSWORD" => Some("from-env".to_string()),
        "SR_PASSWORD" => Some("sr/env".to_string()),
        "TRUSTSTORE_PASSWORD" => Some("store-env".to_string()),
        _ => None,
    };
    let options = ImportOptions { env: Some(&env) };
    let report = parse(ImportSource::Akhq, AKHQ, "application.yml", &options).unwrap();
    let prod = find(&report, "prod");
    assert_eq!(prod.profile.sasl_password.as_deref(), Some("from-env"));
    assert_eq!(
        prod.profile.ssl_truststore_password.as_deref(),
        Some("store-env")
    );
    assert!(
        prod.missing_secrets.is_empty(),
        "{:?}",
        prod.missing_secrets
    );
    assert_eq!(
        prod.profile.schema_registry_url.as_deref(),
        Some("https://sr-user:sr%2Fenv@sr.prod.example.com")
    );
    // Not set: the default after ':' is used.
    let glue = find(&report, "glue");
    assert_eq!(glue.profile.bootstrap_servers, "b-1.msk.example.com:9098");
}

#[test]
fn kafbat_application_yml() {
    let report = run(ImportSource::Kafbat, KAFBAT, "application.yml");
    assert_eq!(names(&report), ["local", "prod"]);
    let local = find(&report, "local");
    assert_eq!(
        local.profile.connect_url.as_deref(),
        Some("http://localhost:8083")
    );
    assert!(!local.profile.read_only);
    assert!(local.warnings.is_empty(), "{:?}", local.warnings);

    let prod = find(&report, "prod");
    let p = &prod.profile;
    assert!(p.read_only);
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_username.as_deref(), Some("ui"));
    assert_eq!(p.sasl_password.as_deref(), Some("ui-secret"));
    // The ssl block goes through the properties, which take Java stores.
    assert_eq!(
        p.ssl_truststore_location.as_deref(),
        Some("/etc/kafkaui/truststore.jks")
    );
    assert_eq!(p.ssl_truststore_password.as_deref(), Some("changeit"));
    assert!(!warned(prod, "ssl.truststore.location"));
    assert!(warned(prod, "first of 2 Schema Registry URLs"));
    // Masked password: missing.
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://sr1.prod.example.com")
    );
    assert_eq!(
        prod.missing_secrets,
        ["Schema Registry password (user 'sr-user')"]
    );
    assert_eq!(
        p.connect_url.as_deref(),
        Some("https://connect-user:connect-pass@connect.prod.example.com")
    );
    assert!(warned(prod, "left out c2"));
    assert_eq!(
        p.ksql_url.as_deref(),
        Some("https://ksql-user:ksql-pass@ksql.prod.example.com")
    );
}

#[test]
fn kafbat_environment_variables() {
    let report = run(ImportSource::Kafbat, KAFBAT_ENV, ".env");
    assert_eq!(names(&report), ["local", "cloud"]);
    let local = find(&report, "local");
    assert_eq!(local.profile.bootstrap_servers, "kafka:29092");
    assert_eq!(
        local.profile.connect_url.as_deref(),
        Some("http://kafka-connect:8083")
    );
    assert!(warned(local, "container-internal"));

    let cloud = find(&report, "cloud");
    let p = &cloud.profile;
    assert!(p.read_only);
    assert_eq!(p.security_protocol, SecurityProtocol::SaslSsl);
    assert_eq!(p.sasl_mechanism, Some(SaslMechanism::Plain));
    assert_eq!(p.sasl_username.as_deref(), Some("KEY"));
    assert_eq!(cloud.missing_secrets, ["SASL password"]);
    assert_eq!(
        p.schema_registry_url.as_deref(),
        Some("https://SRKEY:SRSECRET@psrc.cloud.example.com")
    );

    let report = run(ImportSource::Kafbat, KAFBAT_COMPOSE, "docker-compose.yml");
    let c = find(&report, "compose");
    assert_eq!(c.profile.bootstrap_servers, "broker1.example.com:9092");
    assert_eq!(
        c.profile.ksql_url.as_deref(),
        Some("http://ksqldb.example.com:8088")
    );
}

#[test]
fn wrong_file_for_the_source_is_an_error() {
    let options = ImportOptions::default();
    assert!(parse(ImportSource::Kaf, AKHQ, "a.yml", &options).is_err());
    assert!(parse(ImportSource::Akhq, KAF, "a.yml", &options).is_err());
    assert!(parse(ImportSource::Kafbat, KAF, "a.yml", &options).is_err());
    assert!(parse(ImportSource::KafkaKing, AKHQ, "a.yml", &options).is_err());
}

#[test]
fn yaml_errors_do_not_quote_the_file() {
    let text = "clusters:\n  - name: x\n    SASL: {password: hunter2-yaml\n";
    let err = parse(ImportSource::Kaf, text, "kaf", &ImportOptions::default())
        .unwrap_err()
        .to_string();
    assert!(!err.contains("hunter2"), "{err}");
}

#[test]
fn names_are_normalized_and_deduplicated() {
    assert_eq!(normalize_name("  prod cluster (eu) "), "prod-cluster-eu");
    assert_eq!(normalize_name("!!!"), "imported");
    assert_eq!(normalize_name("a.b_c-d"), "a.b_c-d");
    let text = "clusters:\n- name: dup\n  brokers: [a:1]\n- name: dup\n  brokers: [b:1]\n- name: dup-2\n  brokers: [c:1]\n";
    let report = run(ImportSource::Kaf, text, "kaf");
    assert_eq!(names(&report), ["dup", "dup-2", "dup-2-2"]);
    assert_eq!(report.candidates[1].profile.name, "dup-2");
}

#[test]
fn kerberos_and_hostname_checks_in_properties() {
    let text = "bootstrap.servers=b:9092\nsecurity.protocol=SASL_PLAINTEXT\nsasl.mechanism=GSSAPI\n\
                sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true principal=\"app@EX.COM\";\n\
                enable.ssl.certificate.verification=false\n";
    let report = run(ImportSource::Properties, text, "k.properties");
    let c = find(&report, "k");
    assert!(warned(c, "principal app@EX.COM"));
    assert!(warned(c, "certificate verification"));
    // No username, so nothing to ask for.
    assert!(c.missing_secrets.is_empty());
}

#[test]
fn placeholders_expand_with_defaults() {
    let env = |name: &str| (name == "SET").then(|| "v".to_string());
    assert_eq!(common::expand_placeholders("a${SET}b", &env), "avb");
    assert_eq!(common::expand_placeholders("${UNSET:d:9}", &env), "d:9");
    assert_eq!(common::expand_placeholders("${UNSET:-x}", &env), "x");
    assert_eq!(common::expand_placeholders("${UNSET}", &env), "${UNSET}");
    assert_eq!(common::expand_placeholders("${OPEN", &env), "${OPEN");
}

#[test]
fn unusable_secrets() {
    for v in ["", "  ", "${X}", "****", "<redacted>"] {
        assert!(common::unusable_secret(v), "{v}");
    }
    assert!(!common::unusable_secret("p*ss"));
}

#[test]
fn input_size_is_limited() {
    let big = vec![b'a'; MAX_INPUT_BYTES as usize + 1];
    assert!(read_limited(&big[..], "big").is_err());
    let ok = [b'a'; 10];
    assert_eq!(read_limited(&ok[..], "ok").unwrap(), "aaaaaaaaaa");
    assert!(read_limited(&[0xff, 0xfe][..], "bin").is_err());
}

#[test]
fn source_names_and_default_locations() {
    for source in ImportSource::ALL {
        assert_eq!(ImportSource::parse(source.name()), Some(source));
    }
    assert_eq!(ImportSource::parse("kafkacat"), Some(ImportSource::Kcat));
    assert_eq!(
        ImportSource::parse("Kafka_King"),
        Some(ImportSource::KafkaKing)
    );
    assert_eq!(ImportSource::parse("conduktor"), None);

    let home = Some(PathBuf::from("/home/u"));
    assert_eq!(
        default_locations(
            ImportSource::Kcat,
            home.clone(),
            Some("/x/kcat.conf".into())
        ),
        [
            PathBuf::from("/x/kcat.conf"),
            PathBuf::from("/home/u/.config/kcat.conf"),
            PathBuf::from("/home/u/.config/kafkacat.conf"),
        ]
    );
    assert_eq!(
        default_locations(ImportSource::Kaf, home.clone(), None),
        [PathBuf::from("/home/u/.kaf/config")]
    );
    assert_eq!(
        default_locations(ImportSource::KafkaKing, home.clone(), None),
        [PathBuf::from("/home/u/.kafka-king/config.yaml")]
    );
    assert!(default_locations(ImportSource::Akhq, home, None).is_empty());
}

#[test]
fn empty_yaml_properties_still_turn_off_host_name_checks() {
    let akhq = "akhq:\n  connections:\n    a:\n      properties:\n        \
                bootstrap.servers: b1.example.com:9093\n        security.protocol: SSL\n        \
                ssl.endpoint.identification.algorithm: \"\"\n";
    let report = run(ImportSource::Akhq, akhq, "application.yml");
    assert!(warned(find(&report, "a"), "host name verification"));

    // A null value, and an empty bootstrap property that does not hide
    // the cluster's own bootstrapServers.
    let kafbat =
        "kafka:\n  clusters:\n    - name: k\n      bootstrapServers: k1.example.com:9092\n      \
                  properties:\n        bootstrap.servers: \"\"\n        \
                  ssl.endpoint.identification.algorithm:\n";
    let report = run(ImportSource::Kafbat, kafbat, "application.yml");
    let k = find(&report, "k");
    assert_eq!(k.profile.bootstrap_servers, "k1.example.com:9092");
    assert!(warned(k, "host name verification"));
}

#[test]
fn sasl_without_a_sasl_protocol_is_reported() {
    let text = "bootstrap.servers=b:9092\nsasl.mechanism=PLAIN\n\
                sasl.jaas.config=x.PlainLoginModule required username=\"u\" password=\"p\";\n";
    let report = run(ImportSource::Properties, text, "plain.properties");
    let c = find(&report, "plain");
    assert!(
        warned(c, "security.protocol is PLAINTEXT"),
        "{:?}",
        c.warnings
    );

    let text = format!("security.protocol=SASL_SSL\n{text}");
    let report = run(ImportSource::Properties, &text, "ok.properties");
    assert!(!warned(find(&report, "ok"), "security.protocol is"));
}

#[test]
fn several_login_modules_are_reported() {
    let text = "bootstrap.servers=b:9092\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\n\
                sasl.jaas.config=x.PlainLoginModule required username=\"one\" password=\"p1\"; \
                y.PlainLoginModule required username=\"two\" password=\"p2\";\n";
    let report = run(ImportSource::Properties, text, "two.properties");
    let c = find(&report, "two");
    assert!(warned(c, "2 login modules"), "{:?}", c.warnings);
    assert_eq!(c.profile.sasl_username.as_deref(), Some("one"));
}

#[test]
fn a_login_that_cannot_go_into_the_url_is_reported_without_its_password() {
    let akhq = "akhq:\n  connections:\n    a:\n      properties:\n        \
                bootstrap.servers: b1.example.com:9093\n      schema-registry:\n        \
                url: ${SR_URL}\n        basic-auth-username: sr-user\n        \
                basic-auth-password: hunter2-sr\n";
    let report = run(ImportSource::Akhq, akhq, "application.yml");
    let a = find(&report, "a");
    assert!(
        warned(a, "Schema Registry basic-auth login (user 'sr-user')"),
        "{:?}",
        a.warnings
    );
    assert!(!format!("{:?}", a.warnings).contains("hunter2"));
}

#[test]
fn kafbat_registry_list_warning_hides_url_logins() {
    let kafbat =
        "kafka:\n  clusters:\n    - name: k\n      bootstrapServers: k1.example.com:9092\n      \
                  schemaRegistry: https://u:hunter2@sr1.example.com,https://sr2.example.com\n";
    let report = run(ImportSource::Kafbat, kafbat, "application.yml");
    let k = find(&report, "k");
    assert!(warned(k, "https://sr1.example.com"), "{:?}", k.warnings);
    assert!(!format!("{:?}", k.warnings).contains("hunter2"));
}

#[test]
fn tilde_paths_expand_to_the_home_folder() {
    let home = Some(PathBuf::from("/home/u"));
    assert_eq!(
        expand_home_in("~/.kaf/config", home.clone()),
        PathBuf::from("/home/u").join(".kaf/config")
    );
    assert_eq!(
        expand_home_in(r"~\.kaf\config", home.clone()),
        PathBuf::from("/home/u").join(r".kaf\config")
    );
    assert_eq!(expand_home_in("~", home.clone()), PathBuf::from("/home/u"));
    assert_eq!(
        expand_home_in("~other/x", home.clone()),
        PathBuf::from("~other/x")
    );
    assert_eq!(expand_home_in("a/~/b", home), PathBuf::from("a/~/b"));
    assert_eq!(expand_home_in("~/x", None), PathBuf::from("~/x"));
}
