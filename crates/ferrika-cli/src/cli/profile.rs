use clap::{Args, Subcommand};
use colored::Colorize;
use comfy_table::{Cell, CellAlignment, Color};
use serde_json::json;

use crate::cli::preset::{self, Preset};
use crate::cli::{output, partitioner_parser, GlobalOpts, OutputFormat};
use crate::governance::policy::EffectivePolicy;
use crate::kafka::config::{
    OAuthClientAuth, OAuthMethod, Partitioner, SaslMechanism, SecurityProtocol,
};
use crate::kafka::keystore::{JavaStore, StoreFormat};
use crate::kafka::profile::{ClusterProfile, ProfileStore};

/// Command line arguments for cluster profile management.
#[derive(Args, Debug, Clone)]
pub struct ProfileArgs {
    #[command(subcommand)]
    pub command: ProfileSubcommands,
}

/// Supported subcommands for `ferrika profile`.
#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ProfileSubcommands {
    /// List all configured cluster profiles
    List,
    /// Show detailed configuration for a specific profile (or active profile)
    Show {
        /// Profile name to show (defaults to active profile)
        name: Option<String>,
    },
    /// Add or update a cluster profile
    Add(Box<ProfileAddArgs>),
    /// Switch the active default cluster profile
    Use {
        /// Name of the profile to activate
        name: String,
    },
    /// Move passwords still stored in profiles.json into the OS credential store
    Secure,
    /// Set the producer partitioner of a profile (murmur2_random places keys
    /// like the Java client), or go back to librdkafka's default with --unset
    Partitioner {
        /// Profile name
        name: String,
        /// Partitioner name
        #[arg(
            value_parser = partitioner_parser(),
            required_unless_present = "unset",
            conflicts_with = "unset"
        )]
        partitioner: Option<Partitioner>,
        /// Remove the setting (librdkafka's default, consistent_random)
        #[arg(long)]
        unset: bool,
    },
    /// Decode Protobuf without a Schema Registry: add local .proto files or
    /// descriptor sets and say which topics use which message type (used by
    /// consume -D and MCP peek_messages). Without options, shows the setting
    Protobuf(Box<crate::cli::profile_protobuf::ProfileProtobufArgs>),
    /// Mark a profile read-only (refuse changes to its cluster), or undo it with --off
    ReadOnly {
        /// Profile name
        name: String,
        /// Allow changes again
        #[arg(long)]
        off: bool,
    },
    /// Create or update a profile from a Kafka client .properties file
    /// (NAME -f FILE), or import the connections of another tool: Java
    /// .properties files, kcat, kaf, Kafka-King, AKHQ, Kafbat UI (--from KIND)
    Import(Box<crate::cli::profile_import::ProfileImportArgs>),
    /// Remove a cluster profile from the configuration store
    Remove {
        /// Name of the profile to remove
        name: String,
    },
}

/// Command line arguments for adding or updating a cluster profile.
/// `Debug` is written by hand to redact the SASL password.
#[derive(Args, Clone, PartialEq, Eq)]
pub struct ProfileAddArgs {
    /// Unique nickname for this profile (e.g. "prod", "staging")
    pub name: String,
    /// Kafka bootstrap servers (comma-separated list, e.g. "kafka.prod:9092")
    #[arg(short = 'b', long)]
    pub bootstrap_servers: String,
    /// Optional human-readable description
    #[arg(short = 'd', long)]
    pub description: Option<String>,
    /// Connection preset for a Kafka-compatible broker or managed service:
    /// confluent-cloud, msk-iam, msk-scram, redpanda-cloud, warpstream,
    /// automq. It fills in the security protocol and SASL mechanism the
    /// service expects; flags given explicitly win
    #[arg(long, value_name = "NAME")]
    pub preset: Option<String>,
    /// Security protocol (plaintext, ssl, sasl_plaintext, sasl_ssl; default:
    /// the preset's, else plaintext)
    #[arg(long)]
    pub security_protocol: Option<String>,
    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI, OAUTHBEARER
    /// for OIDC client credentials, AWS-MSK-IAM)
    #[arg(long)]
    pub sasl_mechanism: Option<String>,
    /// SASL username
    #[arg(long)]
    pub sasl_username: Option<String>,
    /// SASL password (visible in the process list; prefer --sasl-password-stdin)
    #[arg(long)]
    pub sasl_password: Option<String>,
    /// Read the SASL password from the first line of stdin
    #[arg(long, conflicts_with = "sasl_password")]
    pub sasl_password_stdin: bool,
    /// SSL CA certificate path
    #[arg(long)]
    pub ssl_ca_location: Option<String>,
    /// SSL client certificate path
    #[arg(long)]
    pub ssl_certificate_location: Option<String>,
    /// SSL client private key path
    #[arg(long)]
    pub ssl_key_location: Option<String>,
    /// Set this profile as currently active
    #[arg(long)]
    pub set_active: bool,
    /// Refuse operations that change this cluster
    #[arg(long)]
    pub read_only: bool,
    /// Schema Registry URL: `schema` commands, Avro/Protobuf/JSON Schema decoding (`consume -D`) and encoding (`produce --schema`), the GUI and MCP
    #[arg(long, value_name = "URL")]
    pub schema_registry: Option<String>,
    /// Schema Registry kind (default: confluent). `apicurio` also decodes Apicurio Registry ids in record headers and eight-byte ids; point `--schema-registry` at its /apis/ccompat/v7 (or v6) API
    #[arg(long, value_parser = ["confluent", "apicurio"], requires = "schema_registry")]
    pub schema_registry_flavor: Option<String>,
    /// Apicurio: read every payload id as an eight-byte global or content id (Apicurio serializers without headers); default: four-byte ids, and eight-byte ids below 2^32
    #[arg(long, value_parser = ["global", "content"], requires = "schema_registry_flavor")]
    pub apicurio_wire_id: Option<String>,
    /// Schema Registry basic-auth user (Confluent Cloud: the Schema Registry API key)
    #[arg(long, requires = "schema_registry")]
    pub schema_registry_user: Option<String>,
    /// Schema Registry basic-auth password (visible in the process list;
    /// prefer --schema-registry-password-stdin)
    #[arg(long, requires = "schema_registry_user")]
    pub schema_registry_password: Option<String>,
    /// Read the Schema Registry password from stdin: the first line, or the
    /// second when --sasl-password-stdin or --oauth-client-secret-stdin reads the first
    #[arg(
        long,
        requires = "schema_registry_user",
        conflicts_with = "schema_registry_password"
    )]
    pub schema_registry_password_stdin: bool,
    /// Kafka Connect REST URL for `ferrika connect` and the GUI
    #[arg(long, value_name = "URL")]
    pub connect: Option<String>,
    /// Producer partitioner for records without an explicit partition:
    /// murmur2_random places keys like the Java client (default:
    /// librdkafka's consistent_random)
    #[arg(long, value_name = "NAME", value_parser = partitioner_parser())]
    pub partitioner: Option<Partitioner>,
    #[command(flatten)]
    pub stores: JavaStoreArgs,
    #[command(flatten)]
    pub ksql: KsqlProfileArgs,
    #[command(flatten)]
    pub oauth: OAuthArgs,
}

/// Java truststore and keystore options of `profile add` (JKS or PKCS#12,
/// as the Java client's `ssl.truststore.*` and `ssl.keystore.*`). `Debug`
/// is written by hand to redact the passwords.
#[derive(Args, Clone, PartialEq, Eq, Default)]
pub struct JavaStoreArgs {
    /// Java truststore (JKS or PKCS#12) with the brokers' CA certificates,
    /// in place of --ssl-ca-location
    #[arg(long, value_name = "PATH", conflicts_with = "ssl_ca_location")]
    pub ssl_truststore_location: Option<String>,
    /// Truststore password (visible in the process list; prefer
    /// --ssl-truststore-password-stdin). A JKS truststore can do without
    #[arg(long, requires = "ssl_truststore_location")]
    pub ssl_truststore_password: Option<String>,
    /// Read the truststore password from stdin: the next line after the
    /// passwords above (SASL, OAuth, Schema Registry, ksqlDB)
    #[arg(
        long,
        requires = "ssl_truststore_location",
        conflicts_with = "ssl_truststore_password"
    )]
    pub ssl_truststore_password_stdin: bool,
    /// Java keystore (JKS or PKCS#12) with the client certificate and key
    /// for mutual TLS, in place of --ssl-certificate-location and
    /// --ssl-key-location. It must hold one private key
    #[arg(
        long,
        value_name = "PATH",
        conflicts_with_all = ["ssl_certificate_location", "ssl_key_location"]
    )]
    pub ssl_keystore_location: Option<String>,
    /// Keystore password (visible in the process list; prefer
    /// --ssl-keystore-password-stdin)
    #[arg(long, requires = "ssl_keystore_location")]
    pub ssl_keystore_password: Option<String>,
    /// Read the keystore password from stdin: the next line after the
    /// truststore password
    #[arg(
        long,
        requires = "ssl_keystore_location",
        conflicts_with = "ssl_keystore_password"
    )]
    pub ssl_keystore_password_stdin: bool,
    /// Private key password: of the PEM key file (--ssl-key-location), or of
    /// the JKS keystore's key entry when it differs from the keystore
    /// password (visible in the process list; prefer --ssl-key-password-stdin)
    #[arg(long)]
    pub ssl_key_password: Option<String>,
    /// Read the private key password from stdin: the next line after the
    /// keystore password
    #[arg(long, conflicts_with = "ssl_key_password")]
    pub ssl_key_password_stdin: bool,
}

impl std::fmt::Debug for JavaStoreArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JavaStoreArgs")
            .field("ssl_truststore_location", &self.ssl_truststore_location)
            .field(
                "ssl_truststore_password",
                &redacted(&self.ssl_truststore_password),
            )
            .field(
                "ssl_truststore_password_stdin",
                &self.ssl_truststore_password_stdin,
            )
            .field("ssl_keystore_location", &self.ssl_keystore_location)
            .field(
                "ssl_keystore_password",
                &redacted(&self.ssl_keystore_password),
            )
            .field(
                "ssl_keystore_password_stdin",
                &self.ssl_keystore_password_stdin,
            )
            .field("ssl_key_password", &redacted(&self.ssl_key_password))
            .field("ssl_key_password_stdin", &self.ssl_key_password_stdin)
            .finish()
    }
}

/// The Java stores and key password `profile add` stores.
#[derive(Default, Clone, PartialEq, Eq)]
struct StoreSettings {
    truststore_location: Option<String>,
    truststore_password: Option<String>,
    keystore_location: Option<String>,
    keystore_password: Option<String>,
    key_password: Option<String>,
}

impl JavaStoreArgs {
    /// The settings, with the passwords asked for on stdin read in order:
    /// truststore, keystore, key.
    fn read(self) -> anyhow::Result<StoreSettings> {
        let from_stdin = |stdin: bool, given: Option<String>| -> anyhow::Result<Option<String>> {
            if stdin {
                Ok(Some(
                    crate::cli::read_password_stdin().map_err(anyhow::Error::msg)?,
                ))
            } else {
                Ok(given)
            }
        };
        Ok(StoreSettings {
            truststore_password: from_stdin(
                self.ssl_truststore_password_stdin,
                self.ssl_truststore_password,
            )?,
            keystore_password: from_stdin(
                self.ssl_keystore_password_stdin,
                self.ssl_keystore_password,
            )?,
            key_password: from_stdin(self.ssl_key_password_stdin, self.ssl_key_password)?,
            truststore_location: self.ssl_truststore_location,
            keystore_location: self.ssl_keystore_location,
        })
    }
}

/// The ksqlDB server of `profile add`. `Debug` is written by hand to redact
/// the password.
#[derive(Args, Clone, PartialEq, Eq, Default)]
pub struct KsqlProfileArgs {
    /// ksqlDB server URL for `ferrika ksql` and the GUI, e.g. http://ksql:8088
    /// (port 8088 when left out)
    #[arg(long = "ksql-url", value_name = "URL")]
    pub ksql_url: Option<String>,
    /// ksqlDB basic-auth user
    #[arg(long = "ksql-user", requires = "ksql_url")]
    pub ksql_user: Option<String>,
    /// ksqlDB password (visible in the process list; prefer --ksql-password-stdin)
    #[arg(long = "ksql-password", requires = "ksql_user")]
    pub ksql_password: Option<String>,
    /// Read the ksqlDB password from stdin: the next line after the other
    /// passwords read from stdin
    #[arg(
        long = "ksql-password-stdin",
        requires = "ksql_user",
        conflicts_with = "ksql_password"
    )]
    pub ksql_password_stdin: bool,
    /// CA certificate (PEM) of the ksqlDB server's TLS certificate (default:
    /// the OS trust store)
    #[arg(long = "ksql-ca-location", requires = "ksql_url", value_name = "PATH")]
    pub ksql_ca_location: Option<String>,
    /// Client certificate (PEM) for mutual TLS with the ksqlDB server
    #[arg(
        long = "ksql-certificate-location",
        requires_all = ["ksql_url", "ksql_key_location"],
        value_name = "PATH"
    )]
    pub ksql_certificate_location: Option<String>,
    /// Client private key (PEM, unencrypted) for mutual TLS with the ksqlDB server
    #[arg(
        long = "ksql-key-location",
        requires_all = ["ksql_url", "ksql_certificate_location"],
        value_name = "PATH"
    )]
    pub ksql_key_location: Option<String>,
}

impl std::fmt::Debug for KsqlProfileArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KsqlProfileArgs")
            .field("ksql_url", &redacted_url(&self.ksql_url))
            .field("ksql_user", &self.ksql_user)
            .field("ksql_password", &redacted(&self.ksql_password))
            .field("ksql_password_stdin", &self.ksql_password_stdin)
            .field("ksql_ca_location", &self.ksql_ca_location)
            .field("ksql_certificate_location", &self.ksql_certificate_location)
            .field("ksql_key_location", &self.ksql_key_location)
            .finish()
    }
}

/// The ksqlDB settings `profile add` stores: the URL with the login in it
/// (the URL then goes to the OS credential store) and the TLS files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct KsqlSettings {
    url: Option<String>,
    ca_location: Option<String>,
    certificate_location: Option<String>,
    key_location: Option<String>,
}

/// SASL OAUTHBEARER options of `profile add`. `Debug` is written by hand
/// to redact the client secret.
#[derive(Args, Clone, PartialEq, Eq, Default)]
pub struct OAuthArgs {
    /// OIDC token endpoint (OAUTHBEARER)
    #[arg(long, value_name = "URL")]
    pub oauth_token_endpoint: Option<String>,
    /// OIDC client id (OAUTHBEARER)
    #[arg(long)]
    pub oauth_client_id: Option<String>,
    /// OIDC client secret (visible in the process list; prefer --oauth-client-secret-stdin)
    #[arg(long)]
    pub oauth_client_secret: Option<String>,
    /// Read the OIDC client secret from the first line of stdin
    #[arg(long, conflicts_with_all = ["oauth_client_secret", "sasl_password_stdin"])]
    pub oauth_client_secret_stdin: bool,
    /// How the client authenticates to the token endpoint: basic (default) or post
    #[arg(long, value_name = "METHOD")]
    pub oauth_client_auth: Option<String>,
    /// OIDC scope
    #[arg(long)]
    pub oauth_scope: Option<String>,
    /// SASL extensions sent with the token, as key=value,key=value
    #[arg(long, value_name = "K=V,...")]
    pub oauth_extensions: Option<String>,
    /// AWS region for AWS-MSK-IAM (default: AWS_REGION or the bootstrap host name)
    #[arg(long)]
    pub aws_region: Option<String>,
    /// AWS shared-config profile for AWS-MSK-IAM (default: AWS_PROFILE or default)
    #[arg(long)]
    pub aws_profile: Option<String>,
}

/// What `Debug` shows in place of a secret that was given.
fn redacted(secret: &Option<String>) -> Option<&'static str> {
    secret.as_ref().map(|_| "<redacted>")
}

/// A URL for `Debug` without its `user:password@` part.
fn redacted_url(url: &Option<String>) -> Option<String> {
    url.as_deref().map(crate::model::format::redact_url)
}

impl std::fmt::Debug for ProfileAddArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileAddArgs")
            .field("name", &self.name)
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("description", &self.description)
            .field("preset", &self.preset)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("sasl_password", &redacted(&self.sasl_password))
            .field("sasl_password_stdin", &self.sasl_password_stdin)
            .field("ssl_ca_location", &self.ssl_ca_location)
            .field("ssl_certificate_location", &self.ssl_certificate_location)
            .field("ssl_key_location", &self.ssl_key_location)
            .field("set_active", &self.set_active)
            .field("read_only", &self.read_only)
            // Their URLs may carry `user:password@`.
            .field("schema_registry", &redacted_url(&self.schema_registry))
            .field("schema_registry_user", &self.schema_registry_user)
            .field(
                "schema_registry_password",
                &redacted(&self.schema_registry_password),
            )
            .field(
                "schema_registry_password_stdin",
                &self.schema_registry_password_stdin,
            )
            .field("schema_registry_flavor", &self.schema_registry_flavor)
            .field("apicurio_wire_id", &self.apicurio_wire_id)
            .field("connect", &redacted_url(&self.connect))
            .field("stores", &self.stores)
            .field("ksql", &self.ksql)
            .field("partitioner", &self.partitioner)
            .field("oauth", &self.oauth)
            .finish()
    }
}

impl std::fmt::Debug for OAuthArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthArgs")
            .field("oauth_token_endpoint", &self.oauth_token_endpoint)
            .field("oauth_client_id", &self.oauth_client_id)
            .field("oauth_client_secret", &redacted(&self.oauth_client_secret))
            .field("oauth_client_secret_stdin", &self.oauth_client_secret_stdin)
            .field("oauth_client_auth", &self.oauth_client_auth)
            .field("oauth_scope", &self.oauth_scope)
            .field("oauth_extensions", &self.oauth_extensions)
            .field("aws_region", &self.aws_region)
            .field("aws_profile", &self.aws_profile)
            .finish()
    }
}

/// Executes the profile command with the provided global options.
pub async fn run(args: ProfileArgs, global: &GlobalOpts) -> anyhow::Result<()> {
    let mut store = ProfileStore::load().map_err(crate::cli::context::with_repair_hint)?;
    // Changing subcommands print one JSON object instead of their messages.
    let json = global.format == OutputFormat::Json;

    match args.command {
        ProfileSubcommands::List => handle_list(&store, global),
        ProfileSubcommands::Show { name } => handle_show(&store, global, name.as_deref()),
        ProfileSubcommands::Add(mut add_args) => {
            // Check the preset before reading secrets from stdin.
            let preset = add_args.preset.as_deref().map(Preset::parse).transpose()?;
            let sasl_password = if add_args.sasl_password_stdin {
                Some(crate::cli::read_password_stdin().map_err(anyhow::Error::msg)?)
            } else {
                add_args.sasl_password
            };
            if add_args.oauth.oauth_client_secret_stdin {
                add_args.oauth.oauth_client_secret =
                    Some(crate::cli::read_password_stdin().map_err(anyhow::Error::msg)?);
            }
            // Stdin is buffered process-wide, so this reads the next line.
            let registry_password = if add_args.schema_registry_password_stdin {
                Some(crate::cli::read_password_stdin().map_err(anyhow::Error::msg)?)
            } else {
                add_args.schema_registry_password
            };
            let schema_registry = registry_url(
                add_args.schema_registry,
                add_args.schema_registry_user.as_deref(),
                registry_password.as_deref(),
            )?;
            let ksql_password = if add_args.ksql.ksql_password_stdin {
                Some(crate::cli::read_password_stdin().map_err(anyhow::Error::msg)?)
            } else {
                add_args.ksql.ksql_password.clone()
            };
            let ksql = KsqlSettings {
                url: ksql_url(
                    add_args.ksql.ksql_url.clone(),
                    add_args.ksql.ksql_user.as_deref(),
                    ksql_password.as_deref(),
                )?,
                ca_location: add_args.ksql.ksql_ca_location.clone(),
                certificate_location: add_args.ksql.ksql_certificate_location.clone(),
                key_location: add_args.ksql.ksql_key_location.clone(),
            };
            let stores = std::mem::take(&mut add_args.stores).read()?;
            let resolved = preset::resolve(
                preset,
                add_args.security_protocol.as_deref(),
                add_args.sasl_mechanism.as_deref(),
            );
            let warnings = match preset {
                Some(p) => preset::missing_settings(
                    p,
                    add_args.sasl_username.is_some(),
                    sasl_password.is_some(),
                    schema_registry.as_deref(),
                ),
                None => Vec::new(),
            };
            let name = add_args.name.clone();
            let set_active = add_args.set_active;
            let is_new = handle_add(
                &mut store,
                add_args.name,
                add_args.bootstrap_servers,
                add_args.description,
                &resolved.security_protocol,
                resolved.sasl_mechanism.as_deref(),
                add_args.sasl_username,
                sasl_password,
                add_args.ssl_ca_location,
                add_args.ssl_certificate_location,
                add_args.ssl_key_location,
                stores,
                add_args.set_active,
                add_args.read_only,
                schema_registry,
                add_args.schema_registry_flavor,
                add_args.apicurio_wire_id,
                add_args.connect,
                ksql,
                add_args.partitioner,
                add_args.oauth,
            )?;
            if json {
                let preset_json = preset.map(|p| {
                    json!({
                        "name": p.name(),
                        "filled": resolved
                            .filled
                            .iter()
                            .map(|(label, value)| json!({ "setting": label, "value": value }))
                            .collect::<Vec<_>>(),
                        "notes": preset::cli_notes(p),
                        "warnings": warnings,
                    })
                });
                let mut value = change_json(&name, if is_new { "created" } else { "updated" });
                value["active"] = set_active.into();
                value["preset"] = preset_json.into();
                if let Some(profile) = store.get(&name) {
                    let tls = tls_setting_warnings(profile);
                    if !tls.is_empty() {
                        value["warnings"] = json!(tls);
                    }
                }
                output::print_json(&value)?;
                return Ok(());
            }
            print_added(&name, is_new, set_active);
            if let Some(p) = preset {
                report_preset(p, &resolved.filled, &warnings);
            }
            if let Some(profile) = store.get(&name) {
                print_store_check(profile);
            }
            Ok(())
        }
        ProfileSubcommands::Use { name } => {
            handle_use(&mut store, &name, json)?;
            Ok(())
        }
        ProfileSubcommands::Remove { name } => {
            handle_remove(&mut store, &name, json)?;
            Ok(())
        }
        ProfileSubcommands::Import(import_args) => {
            crate::cli::profile_import::run(&mut store, *import_args, global)
        }
        ProfileSubcommands::Secure => {
            if !crate::kafka::secrets::enabled() {
                anyhow::bail!(
                    "No OS credential store is in use (unsupported platform or FERRIKA_SECRET_STORE=file)"
                );
            }
            let path = ProfileStore::default_path();
            let before = ProfileStore::load_from_path(&path)?.plaintext_secret_profiles();
            if before.is_empty() {
                if json {
                    output::print_json(&secure_json(&[], &[]))?;
                    return Ok(());
                }
                println!(
                    "{} No passwords are stored in {}.",
                    "✔".green().bold(),
                    path.display()
                );
                return Ok(());
            }
            store.save()?;
            let left = ProfileStore::load_from_path(&path)?.plaintext_secret_profiles();
            if json {
                let moved: Vec<String> = before
                    .iter()
                    .filter(|name| !left.contains(*name))
                    .cloned()
                    .collect();
                output::print_json(&secure_json(&moved, &left))?;
            }
            for name in before.iter().filter(|_| !json) {
                if left.contains(name) {
                    println!(
                        "{} {}: could not be stored in the OS credential store (run with FERRIKA_LOG=warn for the reason)",
                        "✖".red(),
                        name.cyan()
                    );
                } else {
                    println!(
                        "{} {}: passwords moved to the OS credential store",
                        "✔".green().bold(),
                        name.cyan()
                    );
                }
            }
            if !left.is_empty() {
                anyhow::bail!("{} profile(s) still keep passwords in the file", left.len());
            }
            Ok(())
        }
        ProfileSubcommands::Partitioner {
            name,
            partitioner,
            unset,
        } => {
            let partitioner = if unset { None } else { partitioner };
            set_partitioner(&mut store, &name, partitioner)?;
            store.save()?;
            if json {
                let mut value = change_json(&name, "updated");
                value["partitioner"] = partitioner.map(|p| p.as_str()).into();
                value["effective_partitioner"] = effective_partitioner(partitioner).into();
                output::print_json(&value)?;
                return Ok(());
            }
            match partitioner {
                Some(p) => println!(
                    "{} Profile '{}' produces with the {} partitioner.",
                    "✔".green().bold(),
                    name.cyan(),
                    p.as_str().cyan()
                ),
                None => println!(
                    "{} Profile '{}' uses librdkafka's default partitioner ({}).",
                    "✔".green().bold(),
                    name.cyan(),
                    Partitioner::LIBRDKAFKA_DEFAULT.as_str()
                ),
            }
            Ok(())
        }
        ProfileSubcommands::Protobuf(protobuf) => {
            crate::cli::profile_protobuf::handle(&mut store, &protobuf, json)
        }
        ProfileSubcommands::ReadOnly { name, off } => {
            let profile = store
                .profiles
                .get_mut(&name)
                .ok_or_else(|| anyhow::anyhow!("Profile '{name}' not found"))?;
            profile.read_only = !off;
            store.save()?;
            if json {
                let mut value = change_json(&name, "updated");
                value["read_only"] = (!off).into();
                output::print_json(&value)?;
            } else if off {
                println!(
                    "{} Profile '{}' allows changes.",
                    "✔".green().bold(),
                    name.cyan()
                );
            } else {
                println!(
                    "{} Profile '{}' is read-only: commands and GUI actions that change the cluster are refused.",
                    "✔".green().bold(),
                    name.cyan()
                );
            }
            Ok(())
        }
    }
}

/// The Schema Registry URL with `user` and `password` added as basic auth,
/// the form Ferrika keeps them in (the URL then goes to the OS credential
/// store, like the other secrets). Without a user the URL is kept as given.
fn registry_url(
    url: Option<String>,
    user: Option<&str>,
    password: Option<&str>,
) -> anyhow::Result<Option<String>> {
    match (url, user) {
        (Some(url), Some(user)) => {
            let password = password.ok_or_else(|| {
                anyhow::anyhow!(
                    "--schema-registry-user needs --schema-registry-password-stdin (or --schema-registry-password)"
                )
            })?;
            crate::kafka::profile::url_with_basic_auth(&url, user, password)
                .map(Some)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "--schema-registry-user needs a Schema Registry URL like https://host, without credentials in it"
                    )
                })
        }
        (url, _) => Ok(url),
    }
}

/// The ksqlDB URL with `user` and `password` added as basic auth, like
/// [`registry_url`]. Without a user the URL is kept as given.
fn ksql_url(
    url: Option<String>,
    user: Option<&str>,
    password: Option<&str>,
) -> anyhow::Result<Option<String>> {
    match (url, user) {
        (Some(url), Some(user)) => {
            let password = password.ok_or_else(|| {
                anyhow::anyhow!("--ksql-user needs --ksql-password-stdin (or --ksql-password)")
            })?;
            crate::kafka::profile::url_with_basic_auth(&url, user, password)
                .map(Some)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "--ksql-user needs a ksqlDB URL like https://host:8088, without credentials in it"
                    )
                })
        }
        (url, _) => Ok(url),
    }
}

/// Prints what a preset filled in, its notes, and settings still missing.
fn report_preset(p: Preset, filled: &[(&'static str, String)], warnings: &[String]) {
    if filled.is_empty() {
        println!(
            "  Preset {}: every setting it covers was given explicitly.",
            p.name().cyan()
        );
    } else {
        let settings: Vec<String> = filled
            .iter()
            .map(|(label, value)| format!("{label} {value}"))
            .collect();
        println!("  Preset {}: {}.", p.name().cyan(), settings.join(", "));
    }
    for note in preset::cli_notes(p) {
        println!("  {} {note}", "i".blue());
    }
    for warning in warnings {
        eprintln!("  {} {warning}", "!".yellow());
    }
}

/// Shown in place of a stored password.
const MASKED_SECRET: &str = "********";

/// Whether `profile list` shows the ENV column: the policy in force names
/// environments.
fn shows_environments(policy: &EffectivePolicy) -> bool {
    policy.is_active() && !policy.rules.environments.is_empty()
}

/// The policy environment of a profile, judged by its name and bootstrap
/// servers (no cluster metadata is read, so a profile reached through an
/// alias may show another environment than the brokers it reports).
fn profile_environment(policy: &EffectivePolicy, profile: &ClusterProfile) -> Option<String> {
    policy
        .environment(&profile.name, &profile.bootstrap_servers)
        .map(|env| env.name)
}

fn handle_list(store: &ProfileStore, global: &GlobalOpts) -> anyhow::Result<()> {
    let profiles = store.list();
    let policy = crate::governance::policy::current();

    if global.format == OutputFormat::Json {
        let json_list: Vec<_> = profiles
            .iter()
            .map(|(p, is_active)| {
                json!({
                    "name": p.name,
                    "is_active": is_active,
                    "bootstrap_servers": p.bootstrap_servers,
                    "security_protocol": p.security_protocol.as_str(),
                    "description": p.description,
                    "environment": profile_environment(policy, p),
                })
            })
            .collect();
        output::print_json(&json_list)?;
        return Ok(());
    }

    if profiles.is_empty() {
        println!("{}", "No cluster profiles configured.".yellow());
        println!("Add one using: ferrika profile add <NAME> -b <BOOTSTRAP_SERVERS>");
        return Ok(());
    }

    let with_env = shows_environments(policy);
    let mut header = vec![
        Cell::new("ACTIVE")
            .fg(Color::Cyan)
            .set_alignment(CellAlignment::Center),
        Cell::new("PROFILE NAME").fg(Color::Cyan),
        Cell::new("BOOTSTRAP SERVERS").fg(Color::Cyan),
    ];
    if with_env {
        header.push(Cell::new("ENV").fg(Color::Cyan));
    }
    header.push(Cell::new("SECURITY").fg(Color::Cyan));
    header.push(Cell::new("DESCRIPTION").fg(Color::Cyan));
    let mut table = output::table(header);

    for (p, is_active) in profiles {
        let active_cell = if is_active {
            Cell::new("●")
                .fg(Color::Green)
                .set_alignment(CellAlignment::Center)
        } else {
            Cell::new(" ").set_alignment(CellAlignment::Center)
        };

        let name_cell = if is_active {
            Cell::new(&p.name).fg(Color::Green)
        } else {
            Cell::new(&p.name).fg(Color::White)
        };

        let mut row = vec![
            active_cell,
            name_cell,
            Cell::new(&p.bootstrap_servers).fg(Color::DarkCyan),
        ];
        if with_env {
            let env = profile_environment(policy, p);
            row.push(Cell::new(env.as_deref().unwrap_or("-")).fg(Color::Yellow));
        }
        row.push(Cell::new(p.security_protocol.as_str()).fg(Color::Magenta));
        row.push(Cell::new(p.description.as_deref().unwrap_or("-")).fg(Color::DarkGrey));
        table.add_row(row);
    }

    println!("{table}");
    println!(
        "Config file: {}",
        ProfileStore::default_path().display().to_string().cyan()
    );
    Ok(())
}

fn handle_show(
    store: &ProfileStore,
    global: &GlobalOpts,
    name: Option<&str>,
) -> anyhow::Result<()> {
    let profile = match name {
        Some(n) => store
            .get(n)
            .ok_or_else(|| anyhow::anyhow!("Profile '{n}' not found"))?,
        None => store
            .get_active()
            .ok_or_else(|| anyhow::anyhow!("No active profile configured"))?,
    };

    let is_active = store.active_profile.as_deref() == Some(&profile.name);
    let secret_store = if store.uses_keyring(&profile.name) {
        "OS credential store"
    } else {
        "profiles file"
    };
    let has_secret = profile.sasl_password.is_some()
        || profile.ssl_key_password.is_some()
        || profile.ssl_truststore_password.is_some()
        || profile.ssl_keystore_password.is_some()
        || profile.oauth_client_secret.is_some();
    let stores = java_store_reports(profile);
    let tls_warnings = tls_setting_warnings(profile);

    if global.format == OutputFormat::Json {
        let mut val = serde_json::to_value(profile)?;
        if let Some(obj) = val.as_object_mut() {
            obj.insert("is_active".to_string(), json!(is_active));
            // Mask like the table view; JSON output often ends up in logs or tickets.
            for field in [
                "sasl_password",
                "ssl_key_password",
                "ssl_truststore_password",
                "ssl_keystore_password",
                "oauth_client_secret",
            ] {
                if let Some(password) = obj.get_mut(field) {
                    if !password.is_null() {
                        *password = json!(MASKED_SECRET);
                    }
                }
            }
            for field in ["schema_registry_url", "connect_url", "ksql_url"] {
                if let Some(serde_json::Value::String(url)) = obj.get_mut(field) {
                    *url = crate::kafka::profile::mask_url_password(url, MASKED_SECRET);
                }
            }
            if has_secret {
                obj.insert("secret_store".to_string(), json!(secret_store));
            }
            if !tls_warnings.is_empty() {
                obj.insert("warnings".to_string(), json!(tls_warnings));
            }
            if !stores.is_empty() {
                let now = unix_now();
                obj.insert(
                    "java_stores".to_string(),
                    stores.iter().map(|r| r.to_json(now)).collect(),
                );
            }
            obj.insert(
                "effective_partitioner".to_string(),
                json!(effective_partitioner(
                    global.partitioner.or(profile.partitioner)
                )),
            );
        }
        output::print_json(&val)?;
        return Ok(());
    }

    let mut table = output::table(vec![
        Cell::new("PROPERTY").fg(Color::Cyan),
        Cell::new("VALUE").fg(Color::Cyan),
    ]);

    table.add_row(vec![
        Cell::new("Profile Name").fg(Color::White),
        Cell::new(format!(
            "{}{}",
            profile.name,
            if is_active { " (Active)" } else { "" }
        ))
        .fg(if is_active {
            Color::Green
        } else {
            Color::White
        }),
    ]);

    table.add_row(vec![
        Cell::new("Bootstrap Servers").fg(Color::White),
        Cell::new(&profile.bootstrap_servers).fg(Color::DarkCyan),
    ]);

    table.add_row(vec![
        Cell::new("Security Protocol").fg(Color::White),
        Cell::new(profile.security_protocol.as_str()).fg(Color::Magenta),
    ]);

    if let Some(ref mech) = profile.sasl_mechanism {
        table.add_row(vec![
            Cell::new("SASL Mechanism").fg(Color::White),
            Cell::new(mech.as_str()).fg(Color::Yellow),
        ]);
    }

    if let Some(ref user) = profile.sasl_username {
        table.add_row(vec![
            Cell::new("SASL Username").fg(Color::White),
            Cell::new(user).fg(Color::Yellow),
        ]);
    }

    if profile.sasl_password.is_some() {
        table.add_row(vec![
            Cell::new("SASL Password").fg(Color::White),
            Cell::new(MASKED_SECRET).fg(Color::DarkGrey),
        ]);
    }

    if profile.sasl_mechanism == Some(SaslMechanism::Oauthbearer) {
        let method = profile.oauth_method.unwrap_or_default();
        let mut rows = vec![("OAuth Token Source", method.as_str().to_string())];
        let mut optional = |label: &'static str, value: &Option<String>| {
            if let Some(v) = value {
                rows.push((label, v.clone()));
            }
        };
        match method {
            OAuthMethod::Oidc => {
                optional("OAuth Token Endpoint", &profile.oauth_token_endpoint);
                optional("OAuth Client ID", &profile.oauth_client_id);
                optional(
                    "OAuth Client Secret",
                    &profile
                        .oauth_client_secret
                        .as_ref()
                        .map(|_| MASKED_SECRET.to_string()),
                );
                optional(
                    "OAuth Client Auth",
                    &profile
                        .oauth_client_auth
                        .map(|a| client_auth_name(a).to_string()),
                );
                optional("OAuth Scope", &profile.oauth_scope);
            }
            OAuthMethod::AwsMskIam => {
                optional("AWS Region", &profile.aws_region);
                optional("AWS Profile", &profile.aws_profile);
            }
        }
        if !profile.oauth_extensions.is_empty() {
            rows.push((
                "OAuth Extensions",
                crate::kafka::oauth::format_extensions(&profile.oauth_extensions),
            ));
        }
        for (label, value) in rows {
            table.add_row(vec![
                Cell::new(label).fg(Color::White),
                Cell::new(value).fg(Color::Yellow),
            ]);
        }
    }

    if has_secret {
        table.add_row(vec![
            Cell::new("Secrets Stored In").fg(Color::White),
            Cell::new(secret_store).fg(Color::DarkGrey),
        ]);
    }

    if let Some(ref ca) = profile.ssl_ca_location {
        table.add_row(vec![
            Cell::new("SSL CA Location").fg(Color::White),
            Cell::new(ca).fg(Color::Blue),
        ]);
    }

    if let Some(ref cert) = profile.ssl_certificate_location {
        table.add_row(vec![
            Cell::new("SSL Certificate").fg(Color::White),
            Cell::new(cert).fg(Color::Blue),
        ]);
    }

    if let Some(ref key) = profile.ssl_key_location {
        table.add_row(vec![
            Cell::new("SSL Key Location").fg(Color::White),
            Cell::new(key).fg(Color::Blue),
        ]);
    }

    let now = unix_now();
    for report in &stores {
        table.add_row(vec![
            Cell::new(report.label()).fg(Color::White),
            Cell::new(&report.location).fg(Color::Blue),
        ]);
        table.add_row(vec![
            Cell::new(format!("{} Entries", report.label())).fg(Color::White),
            Cell::new(report.lines(now).join("\n")).fg(if report.result.is_ok() {
                Color::Yellow
            } else {
                Color::Red
            }),
        ]);
    }
    if !tls_warnings.is_empty() {
        table.add_row(vec![
            Cell::new("Warnings").fg(Color::White),
            Cell::new(tls_warnings.join("\n")).fg(Color::Red),
        ]);
    }
    for (label, password) in [
        ("SSL Truststore Password", &profile.ssl_truststore_password),
        ("SSL Keystore Password", &profile.ssl_keystore_password),
        ("SSL Key Password", &profile.ssl_key_password),
    ] {
        if password.is_some() {
            table.add_row(vec![
                Cell::new(label).fg(Color::White),
                Cell::new(MASKED_SECRET).fg(Color::DarkGrey),
            ]);
        }
    }

    if let Some(ref url) = profile.ksql_url {
        table.add_row(vec![
            Cell::new("ksqlDB URL").fg(Color::White),
            Cell::new(crate::kafka::profile::mask_url_password(url, MASKED_SECRET)).fg(Color::Blue),
        ]);
    }
    for (label, value) in [
        ("ksqlDB CA Location", &profile.ksql_ca_location),
        ("ksqlDB Certificate", &profile.ksql_certificate_location),
        ("ksqlDB Key Location", &profile.ksql_key_location),
    ] {
        if let Some(value) = value {
            table.add_row(vec![
                Cell::new(label).fg(Color::White),
                Cell::new(value).fg(Color::Blue),
            ]);
        }
    }
    if let Some(ref protobuf) = profile.protobuf {
        let mut lines: Vec<String> = protobuf
            .proto_files
            .iter()
            .chain(&protobuf.descriptor_sets)
            .cloned()
            .collect();
        lines.extend(protobuf.topics.iter().map(|rule| {
            format!(
                "{}: {}",
                rule.topic,
                crate::cli::profile_protobuf::rule_text(rule)
            )
        }));
        table.add_row(vec![
            Cell::new("Protobuf Types").fg(Color::White),
            Cell::new(lines.join("\n")).fg(Color::Blue),
        ]);
    }
    table.add_row(vec![
        Cell::new("Partitioner").fg(Color::White),
        Cell::new(partitioner_row(global.partitioner, profile.partitioner)).fg(
            if global.partitioner.or(profile.partitioner).is_some() {
                Color::Yellow
            } else {
                Color::DarkGrey
            },
        ),
    ]);

    if let Some(ref desc) = profile.description {
        table.add_row(vec![
            Cell::new("Description").fg(Color::White),
            Cell::new(desc).fg(Color::DarkGrey),
        ]);
    }

    println!("{table}");
    Ok(())
}

fn parse_security_protocol(s: &str) -> anyhow::Result<SecurityProtocol> {
    match s.to_lowercase().as_str() {
        "plaintext" => Ok(SecurityProtocol::Plaintext),
        "ssl" => Ok(SecurityProtocol::Ssl),
        "sasl_plaintext" | "sasl-plaintext" => Ok(SecurityProtocol::SaslPlaintext),
        "sasl_ssl" | "sasl-ssl" => Ok(SecurityProtocol::SaslSsl),
        other => anyhow::bail!(
            "Unsupported security protocol '{other}'. Supported: plaintext, ssl, sasl_plaintext, sasl_ssl"
        ),
    }
}

/// The SASL mechanism and, for OAUTHBEARER, the token source
/// (`AWS-MSK-IAM` is OAUTHBEARER with MSK IAM tokens).
fn parse_mechanism(s: &str) -> anyhow::Result<(SaslMechanism, Option<OAuthMethod>)> {
    match s.to_uppercase().as_str() {
        "PLAIN" => Ok((SaslMechanism::Plain, None)),
        "SCRAM-SHA-256" | "SCRAM_SHA_256" | "SCRAM256" => Ok((SaslMechanism::ScramSha256, None)),
        "SCRAM-SHA-512" | "SCRAM_SHA_512" | "SCRAM512" => Ok((SaslMechanism::ScramSha512, None)),
        "GSSAPI" => Ok((SaslMechanism::Gssapi, None)),
        "OAUTHBEARER" => Ok((SaslMechanism::Oauthbearer, Some(OAuthMethod::Oidc))),
        "AWS-MSK-IAM" | "AWS_MSK_IAM" => {
            Ok((SaslMechanism::Oauthbearer, Some(OAuthMethod::AwsMskIam)))
        }
        other => anyhow::bail!(
            "Unsupported SASL mechanism '{other}'. Supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI, OAUTHBEARER, AWS-MSK-IAM"
        ),
    }
}

fn client_auth_name(auth: OAuthClientAuth) -> &'static str {
    match auth {
        OAuthClientAuth::Basic => "basic",
        OAuthClientAuth::Post => "post",
    }
}

fn parse_client_auth(s: &str) -> anyhow::Result<OAuthClientAuth> {
    match s.to_lowercase().as_str() {
        "basic" | "client_secret_basic" => Ok(OAuthClientAuth::Basic),
        "post" | "client_secret_post" => Ok(OAuthClientAuth::Post),
        other => anyhow::bail!("Unsupported OAuth client auth '{other}'. Supported: basic, post"),
    }
}

/// Copies the OAUTHBEARER options onto `profile` and checks that the
/// mechanism's required settings are there.
fn apply_oauth(
    profile: &mut ClusterProfile,
    method: Option<OAuthMethod>,
    oauth: OAuthArgs,
) -> anyhow::Result<()> {
    let given = oauth.oauth_token_endpoint.is_some()
        || oauth.oauth_client_id.is_some()
        || oauth.oauth_client_secret.is_some()
        || oauth.oauth_scope.is_some()
        || oauth.oauth_extensions.is_some()
        || oauth.oauth_client_auth.is_some()
        || oauth.aws_region.is_some()
        || oauth.aws_profile.is_some();
    if profile.sasl_mechanism != Some(SaslMechanism::Oauthbearer) {
        if given {
            anyhow::bail!(
                "--oauth-* and --aws-* options need --sasl-mechanism oauthbearer or aws-msk-iam"
            );
        }
        return Ok(());
    }
    if !matches!(
        profile.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    ) {
        anyhow::bail!("SASL OAUTHBEARER needs --security-protocol sasl_ssl (or sasl_plaintext)");
    }
    profile.oauth_method = method;
    profile.oauth_token_endpoint = oauth.oauth_token_endpoint;
    profile.oauth_client_id = oauth.oauth_client_id;
    profile.oauth_client_secret = oauth.oauth_client_secret;
    profile.oauth_client_auth = oauth
        .oauth_client_auth
        .as_deref()
        .map(parse_client_auth)
        .transpose()?;
    profile.oauth_scope = oauth.oauth_scope;
    profile.oauth_extensions = match oauth.oauth_extensions.as_deref() {
        Some(text) => crate::kafka::oauth::parse_extensions(text)?,
        None => Default::default(),
    };
    profile.aws_region = oauth.aws_region;
    profile.aws_profile = oauth.aws_profile;
    profile.to_kafka_config().validate()?;
    Ok(())
}

/// Sets (or with `None` removes) the partitioner of profile `name`.
fn set_partitioner(
    store: &mut ProfileStore,
    name: &str,
    partitioner: Option<Partitioner>,
) -> anyhow::Result<()> {
    let profile = store
        .profiles
        .get_mut(name)
        .ok_or_else(|| anyhow::anyhow!("Profile '{name}' not found"))?;
    profile.partitioner = partitioner;
    Ok(())
}

/// The partitioner producers use with `configured`: it, else librdkafka's default.
fn effective_partitioner(configured: Option<Partitioner>) -> &'static str {
    configured
        .unwrap_or(Partitioner::LIBRDKAFKA_DEFAULT)
        .as_str()
}

/// The partitioner row of `profile show`: `--partitioner` wins over the
/// profile, which wins over librdkafka's default.
fn partitioner_row(flag: Option<Partitioner>, profile: Option<Partitioner>) -> String {
    match (flag, profile) {
        (Some(p), _) => format!("{p} (--partitioner)"),
        (None, Some(p)) => p.to_string(),
        (None, None) => format!("{} (librdkafka default)", Partitioner::LIBRDKAFKA_DEFAULT),
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_add(
    store: &mut ProfileStore,
    name: String,
    bootstrap_servers: String,
    description: Option<String>,
    sec_proto: &str,
    sasl_mech: Option<&str>,
    sasl_user: Option<String>,
    sasl_pass: Option<String>,
    ssl_ca: Option<String>,
    ssl_cert: Option<String>,
    ssl_key: Option<String>,
    stores: StoreSettings,
    set_active: bool,
    read_only: bool,
    schema_registry: Option<String>,
    schema_registry_flavor: Option<String>,
    apicurio_wire_id: Option<String>,
    connect: Option<String>,
    ksql: KsqlSettings,
    partitioner: Option<Partitioner>,
    oauth: OAuthArgs,
) -> anyhow::Result<bool> {
    let protocol = parse_security_protocol(sec_proto)?;
    let (mechanism, oauth_method) = match sasl_mech {
        Some(m) => {
            let (mechanism, method) = parse_mechanism(m)?;
            (Some(mechanism), method)
        }
        None => (None, None),
    };

    let mut profile = ClusterProfile::new(&name, &bootstrap_servers);
    profile.description = description;
    profile.security_protocol = protocol;
    profile.sasl_mechanism = mechanism;
    profile.sasl_username = sasl_user;
    profile.sasl_password = sasl_pass;
    profile.ssl_ca_location = ssl_ca;
    profile.ssl_certificate_location = ssl_cert;
    profile.ssl_key_location = ssl_key;
    if stores.key_password.is_some()
        && profile.ssl_key_location.is_none()
        && stores.keystore_location.is_none()
    {
        anyhow::bail!("--ssl-key-password needs --ssl-key-location or --ssl-keystore-location");
    }
    profile.ssl_truststore_location = stores.truststore_location;
    profile.ssl_truststore_password = stores.truststore_password;
    profile.ssl_keystore_location = stores.keystore_location;
    profile.ssl_keystore_password = stores.keystore_password;
    profile.ssl_key_password = stores.key_password;
    profile.read_only = read_only;
    profile.schema_registry_url = schema_registry;
    profile.schema_registry_flavor = schema_registry_flavor;
    profile.apicurio_wire_id = apicurio_wire_id;
    profile.connect_url = connect;
    profile.ksql_url = ksql.url;
    profile.ksql_ca_location = ksql.ca_location;
    profile.ksql_certificate_location = ksql.certificate_location;
    profile.ksql_key_location = ksql.key_location;
    profile.partitioner = partitioner;
    apply_oauth(&mut profile, oauth_method, oauth)?;

    let is_new = !store.profiles.contains_key(&name);
    if let Some(existing) = store.profiles.get(&name) {
        report_replaced(&name, &carry_over(existing, &mut profile));
    }
    store.add(profile, set_active);
    store.save()?;
    Ok(is_new)
}

/// The messages `profile add` prints after saving a profile.
fn print_added(name: &str, is_new: bool, set_active: bool) {
    if is_new {
        println!(
            "{} Profile '{}' successfully created.",
            "✔".green().bold(),
            name.cyan().bold()
        );
    } else {
        println!(
            "{} Profile '{}' successfully updated.",
            "✔".green().bold(),
            name.cyan().bold()
        );
    }
    if set_active {
        println!("  Active profile set to '{}'.", name.cyan());
    }
}

/// The JSON a changing `profile` subcommand prints: the profile and what
/// happened to it (`created`, `updated`, `imported`, `activated`,
/// `removed`). Never carries settings or secrets.
pub(crate) fn change_json(name: &str, result: &str) -> serde_json::Value {
    json!({ "profile": name, "result": result })
}

/// The JSON of `profile secure`: profiles whose passwords moved to the OS
/// credential store, and those still keeping them in the file.
fn secure_json(moved: &[String], left: &[String]) -> serde_json::Value {
    json!({ "moved": moved, "still_in_file": left })
}

/// What replacing `existing` with `new` (same name) keeps and drops.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Replaced {
    /// `existing` was read-only, so `new` stays read-only.
    kept_read_only: bool,
    /// Settings `existing` had and `new` does not.
    dropped: Vec<&'static str>,
}

/// Keeps what an update must not lose silently: the read-only mark (only
/// `profile read-only --off` lifts it) and the passwords of key and store
/// files that stay the same when no new one is given. Lists the other
/// settings the new profile leaves out, which `add` and `import` replace.
pub(crate) fn carry_over(existing: &ClusterProfile, new: &mut ClusterProfile) -> Replaced {
    let mut replaced = Replaced::default();
    if existing.read_only && !new.read_only {
        new.read_only = true;
        replaced.kept_read_only = true;
    }
    let same = |a: &Option<String>, b: &Option<String>| a.is_some() && a == b;

    if new.schema_registry_flavor.is_none()
        && same(&new.schema_registry_url, &existing.schema_registry_url)
    {
        new.schema_registry_flavor = existing.schema_registry_flavor.clone();
    }

    if new.apicurio_wire_id.is_none()
        && same(&new.schema_registry_url, &existing.schema_registry_url)
    {
        new.apicurio_wire_id = existing.apicurio_wire_id.clone();
    }

    // No `add` option sets it.
    if new.protobuf.is_none() {
        new.protobuf = existing.protobuf.clone();
    }
    if new.ssl_key_password.is_none()
        && (same(&new.ssl_key_location, &existing.ssl_key_location)
            || same(&new.ssl_keystore_location, &existing.ssl_keystore_location))
    {
        new.ssl_key_password = existing.ssl_key_password.clone();
    }
    if new.ssl_truststore_password.is_none()
        && same(
            &new.ssl_truststore_location,
            &existing.ssl_truststore_location,
        )
    {
        new.ssl_truststore_password = existing.ssl_truststore_password.clone();
    }
    if new.ssl_keystore_password.is_none()
        && same(&new.ssl_keystore_location, &existing.ssl_keystore_location)
    {
        new.ssl_keystore_password = existing.ssl_keystore_password.clone();
    }
    let settings: [(&'static str, bool, bool); 10] = [
        (
            "SASL password",
            existing.sasl_password.is_some(),
            new.sasl_password.is_some(),
        ),
        (
            "OAuth client secret",
            existing.oauth_client_secret.is_some(),
            new.oauth_client_secret.is_some(),
        ),
        (
            "SSL key password",
            existing.ssl_key_password.is_some(),
            new.ssl_key_password.is_some(),
        ),
        (
            "SSL truststore password",
            existing.ssl_truststore_password.is_some(),
            new.ssl_truststore_password.is_some(),
        ),
        (
            "SSL keystore password",
            existing.ssl_keystore_password.is_some(),
            new.ssl_keystore_password.is_some(),
        ),
        (
            "Schema Registry URL",
            existing.schema_registry_url.is_some(),
            new.schema_registry_url.is_some(),
        ),
        (
            "Connect URL",
            existing.connect_url.is_some(),
            new.connect_url.is_some(),
        ),
        (
            "ksqlDB URL",
            existing.ksql_url.is_some(),
            new.ksql_url.is_some(),
        ),
        (
            "description",
            existing.description.is_some(),
            new.description.is_some(),
        ),
        (
            "partitioner",
            existing.partitioner.is_some(),
            new.partitioner.is_some(),
        ),
    ];
    replaced.dropped = settings
        .into_iter()
        .filter(|(_, had, has)| *had && !*has)
        .map(|(what, _, _)| what)
        .collect();
    replaced
}

/// A Java store of a profile, read with the profile's passwords, for
/// `profile show` and `profile add`.
struct StoreReport {
    /// `truststore` or `keystore`.
    role: &'static str,
    location: String,
    /// The store, or why it cannot be used (never with a password in it).
    result: Result<JavaStore, String>,
}

/// Reads the truststore and keystore a profile names.
fn java_store_reports(profile: &ClusterProfile) -> Vec<StoreReport> {
    let mut reports = Vec::new();
    if let Some(path) = &profile.ssl_truststore_location {
        let result = JavaStore::read_truststore(path, profile.ssl_truststore_password.as_deref())
            .map_err(|e| e.to_string())
            .and_then(|store| {
                if store.trusted.is_empty() {
                    Err("no trusted certificate in the truststore".to_string())
                } else {
                    Ok(store)
                }
            });
        reports.push(StoreReport {
            role: "truststore",
            location: path.clone(),
            result,
        });
    }
    if let Some(path) = &profile.ssl_keystore_location {
        let result = JavaStore::read(
            path,
            profile.ssl_keystore_password.as_deref(),
            profile.ssl_key_password.as_deref(),
        )
        .map_err(|e| e.to_string())
        .and_then(|store| match store.single_key() {
            Ok(_) => Ok(store),
            Err(e) => Err(e.to_string()),
        });
        reports.push(StoreReport {
            role: "keystore",
            location: path.clone(),
            result,
        });
    }
    reports
}

/// The current time, Unix seconds.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

impl StoreReport {
    fn label(&self) -> &'static str {
        match self.role {
            "truststore" => "SSL Truststore",
            _ => "SSL Keystore",
        }
    }

    /// One line per entry: alias, kind, subject and expiry; or the error.
    fn lines(&self, now: i64) -> Vec<String> {
        let store = match &self.result {
            Ok(store) => store,
            Err(e) => return vec![format!("cannot be used: {e}")],
        };
        store
            .entries()
            .iter()
            .map(|e| {
                let kind = if e.private_key {
                    format!("private key, chain of {}", e.chain_length)
                } else {
                    "trusted certificate".to_string()
                };
                let expiry = match e.not_after_text() {
                    Some(t) if e.expired_at(now) => format!("EXPIRED {t}"),
                    Some(t) => format!("valid until {t}"),
                    None => "validity unknown".to_string(),
                };
                format!(
                    "{} {} ({kind}): {} · {expiry}",
                    store.format.as_str(),
                    e.alias,
                    e.subject
                )
            })
            .collect()
    }

    fn to_json(&self, now: i64) -> serde_json::Value {
        let mut value = json!({ "role": self.role, "location": self.location });
        match &self.result {
            Ok(store) => {
                value["format"] = json!(store.format.as_str());
                value["entries"] = store
                    .entries()
                    .iter()
                    .map(|e| {
                        json!({
                            "alias": e.alias,
                            "type": if e.private_key { "private_key" } else { "trusted_certificate" },
                            "subject": e.subject,
                            "issuer": e.issuer,
                            "not_after": e.not_after_text(),
                            "expired": e.expired_at(now),
                            "chain_length": e.chain_length,
                        })
                    })
                    .collect();
            }
            Err(e) => value["error"] = json!(e),
        }
        value
    }
}

/// TLS settings of a profile that have no effect: TLS files and stores
/// with a protocol that does not use TLS, and a key password next to a
/// PKCS#12 keystore (whose key the keystore password protects).
fn tls_setting_warnings(profile: &ClusterProfile) -> Vec<String> {
    let mut warnings = Vec::new();
    if !profile.security_protocol.uses_tls() {
        let set: Vec<&str> = [
            ("ssl_ca_location", profile.ssl_ca_location.is_some()),
            (
                "ssl_certificate_location",
                profile.ssl_certificate_location.is_some(),
            ),
            ("ssl_key_location", profile.ssl_key_location.is_some()),
            ("ssl_key_password", profile.ssl_key_password.is_some()),
            (
                "ssl_truststore_location",
                profile.ssl_truststore_location.is_some(),
            ),
            (
                "ssl_keystore_location",
                profile.ssl_keystore_location.is_some(),
            ),
        ]
        .into_iter()
        .filter_map(|(name, set)| set.then_some(name))
        .collect();
        if !set.is_empty() {
            warnings.push(format!(
                "{} {} ignored: security protocol {} does not use TLS (use SSL or SASL_SSL)",
                set.join(", "),
                if set.len() == 1 { "is" } else { "are" },
                profile.security_protocol.as_str().to_uppercase()
            ));
        }
    }
    let pkcs12_keystore = profile
        .ssl_keystore_location
        .as_deref()
        .and_then(StoreFormat::of_file)
        == Some(StoreFormat::Pkcs12);
    if pkcs12_keystore && profile.ssl_key_password.is_some() {
        warnings.push(
            "ssl_key_password is ignored with a PKCS#12 keystore: the keystore password \
             protects its key"
                .to_string(),
        );
    }
    warnings
}

/// After `profile add`: what the profile's Java stores hold, or why they
/// cannot be used yet, and TLS settings without effect (warnings; the
/// profile is saved either way).
fn print_store_check(profile: &ClusterProfile) {
    for warning in tls_setting_warnings(profile) {
        eprintln!("  {} {warning}", "!".yellow());
    }
    let now = unix_now();
    for report in java_store_reports(profile) {
        match &report.result {
            Ok(_) => {
                println!("  {} {} {}:", "i".blue(), report.role, report.location);
                for line in report.lines(now) {
                    println!("    {line}");
                }
            }
            Err(e) => eprintln!(
                "  {} The {} {} cannot be used yet: {e}",
                "!".yellow(),
                report.role,
                report.location
            ),
        }
    }
}

pub(crate) fn report_replaced(name: &str, replaced: &Replaced) {
    if replaced.kept_read_only {
        eprintln!(
            "  {} '{name}' stays read-only (`ferrika profile read-only {name} --off` lifts it).",
            "!".yellow()
        );
    }
    if !replaced.dropped.is_empty() {
        eprintln!(
            "  {} The new settings replace the old ones; not given, so removed: {}.",
            "!".yellow(),
            replaced.dropped.join(", ")
        );
    }
}

fn handle_use(store: &mut ProfileStore, name: &str, json: bool) -> anyhow::Result<()> {
    store.set_active(name)?;
    store.save()?;
    if json {
        output::print_json(&change_json(name, "activated"))?;
        return Ok(());
    }
    println!(
        "{} Switched active cluster profile to '{}'.",
        "✔".green().bold(),
        name.cyan().bold()
    );
    Ok(())
}

fn handle_remove(store: &mut ProfileStore, name: &str, json: bool) -> anyhow::Result<()> {
    store.remove(name)?;
    store.save()?;
    if json {
        let mut value = change_json(name, "removed");
        value["active_profile"] = store.active_profile.clone().into();
        output::print_json(&value)?;
        return Ok(());
    }
    println!(
        "{} Profile '{}' removed from configuration.",
        "✔".green().bold(),
        name.cyan().bold()
    );
    if let Some(ref active) = store.active_profile {
        println!("  Active profile is now '{}'.", active.cyan());
    } else {
        println!("  No active profile remains.");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_change_json_names_the_profile_and_result_only() {
        assert_eq!(
            change_json("prod", "removed"),
            json!({"profile": "prod", "result": "removed"})
        );
        assert_eq!(
            secure_json(&["a".to_string()], &[]),
            json!({"moved": ["a"], "still_in_file": []})
        );
    }

    #[test]
    fn profile_list_shows_the_policy_environment() {
        use crate::governance::test_policy;
        use crate::model::policy::CopyDownRule;
        let policy = test_policy::environments(CopyDownRule::Allow);
        assert!(shows_environments(&policy));
        assert!(!shows_environments(&test_policy::none()));
        assert!(!shows_environments(&test_policy::masking()));
        let env = |name: &str, bootstrap: &str| {
            profile_environment(&policy, &ClusterProfile::new(name, bootstrap))
        };
        assert_eq!(env("prod-eu", "10.0.0.1:9092").as_deref(), Some("prod"));
        assert_eq!(
            env("local", "kafka1.prod.corp:9092").as_deref(),
            Some("prod")
        );
        assert_eq!(env("dev", "localhost:9092").as_deref(), Some("dev"));
        assert_eq!(env("laptop", "10.1.1.1:9092"), None);
    }

    #[test]
    fn updating_a_profile_keeps_read_only_and_names_what_it_drops() {
        let mut old = ClusterProfile::new("prod", "a:9092");
        old.read_only = true;
        old.sasl_password = Some("pw".into());
        old.schema_registry_url = Some("https://sr".into());
        old.ssl_key_location = Some("/k.pem".into());
        old.ssl_key_password = Some("keypw".into());
        old.protobuf = Some(crate::codec::proto_local::ProtobufDecoding {
            proto_files: vec!["/p/a.proto".into()],
            ..Default::default()
        });
        let mut new = ClusterProfile::new("prod", "b:9092");
        new.ssl_key_location = Some("/k.pem".into());
        let replaced = carry_over(&old, &mut new);
        assert!(new.read_only);
        assert_eq!(new.ssl_key_password.as_deref(), Some("keypw"));
        // No `add` option sets the Protobuf section: it is kept.
        assert_eq!(new.protobuf, old.protobuf);
        assert_eq!(
            replaced,
            Replaced {
                kept_read_only: true,
                dropped: vec!["SASL password", "Schema Registry URL"],
            }
        );

        // Another key file: its old password is not carried over.
        let mut other_key = ClusterProfile::new("prod", "b:9092");
        other_key.ssl_key_location = Some("/new.pem".into());
        let replaced = carry_over(&old, &mut other_key);
        assert_eq!(other_key.ssl_key_password, None);
        assert!(replaced.dropped.contains(&"SSL key password"));
    }

    #[test]
    fn the_registry_flavour_stays_with_the_same_registry_url() {
        let mut old = ClusterProfile::new("prod", "a:9092");
        old.schema_registry_url = Some("http://r/apis/ccompat/v7".into());
        old.schema_registry_flavor = Some("apicurio".into());
        old.apicurio_wire_id = Some("content".into());
        let mut same = ClusterProfile::new("prod", "b:9092");
        same.schema_registry_url = old.schema_registry_url.clone();
        carry_over(&old, &mut same);
        assert_eq!(same.schema_registry_flavor.as_deref(), Some("apicurio"));
        assert_eq!(same.apicurio_wire_id.as_deref(), Some("content"));

        // Set again: the new value wins.
        let mut confluent = ClusterProfile::new("prod", "b:9092");
        confluent.schema_registry_url = old.schema_registry_url.clone();
        confluent.schema_registry_flavor = Some("confluent".into());
        carry_over(&old, &mut confluent);
        assert_eq!(
            confluent.schema_registry_flavor.as_deref(),
            Some("confluent")
        );

        // Another registry: nothing is carried over.
        let mut other = ClusterProfile::new("prod", "b:9092");
        other.schema_registry_url = Some("http://sr:8081".into());
        carry_over(&old, &mut other);
        assert_eq!(other.schema_registry_flavor, None);
        assert_eq!(other.apicurio_wire_id, None);
    }

    /// A keystore fixture of ferrika-core, as a path string.
    fn store_fixture(name: &str) -> String {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../ferrika-core/testdata/keystores")
            .join(name)
            .display()
            .to_string()
    }

    #[test]
    fn java_store_flags_parse_conflict_and_stay_out_of_debug() {
        use clap::Parser;
        let parse = |extra: &[&str]| {
            let mut args = vec!["ferrika", "profile", "add", "prod", "-b", "k:9093"];
            args.extend_from_slice(extra);
            <crate::cli::app::Cli as Parser>::try_parse_from(args)
        };
        let cli = parse(&[
            "--ssl-truststore-location",
            "/t.jks",
            "--ssl-truststore-password",
            "hunter2-trust",
            "--ssl-keystore-location",
            "/k.p12",
            "--ssl-keystore-password",
            "hunter2-store",
            "--ssl-key-password",
            "hunter2-key",
        ])
        .unwrap();
        let shown = format!("{cli:?}");
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(
            shown.contains("/t.jks") && shown.contains("/k.p12"),
            "{shown}"
        );
        // Java stores replace the PEM files; both at once is refused.
        assert!(parse(&[
            "--ssl-truststore-location",
            "/t",
            "--ssl-ca-location",
            "/ca"
        ])
        .is_err());
        assert!(parse(&[
            "--ssl-keystore-location",
            "/k",
            "--ssl-key-location",
            "/k.pem"
        ])
        .is_err());
        // A password needs its store.
        assert!(parse(&["--ssl-keystore-password", "x"]).is_err());
        assert!(parse(&["--ssl-truststore-password-stdin"]).is_err());
        assert!(parse(&["--ssl-key-password", "x", "--ssl-key-password-stdin"]).is_err());
    }

    #[test]
    fn java_store_passwords_carry_over_while_the_file_stays() {
        let mut old = ClusterProfile::new("prod", "a:9093");
        old.ssl_truststore_location = Some("/t.jks".into());
        old.ssl_truststore_password = Some("t".into());
        old.ssl_keystore_location = Some("/k.jks".into());
        old.ssl_keystore_password = Some("k".into());
        old.ssl_key_password = Some("kp".into());
        let mut new = ClusterProfile::new("prod", "a:9093");
        new.ssl_truststore_location = Some("/t.jks".into());
        new.ssl_keystore_location = Some("/k.jks".into());
        let replaced = carry_over(&old, &mut new);
        assert!(replaced.dropped.is_empty(), "{replaced:?}");
        assert_eq!(new.ssl_truststore_password.as_deref(), Some("t"));
        assert_eq!(new.ssl_keystore_password.as_deref(), Some("k"));
        assert_eq!(new.ssl_key_password.as_deref(), Some("kp"));

        let mut moved = ClusterProfile::new("prod", "a:9093");
        moved.ssl_keystore_location = Some("/other.p12".into());
        let replaced = carry_over(&old, &mut moved);
        assert_eq!(moved.ssl_keystore_password, None);
        assert_eq!(
            replaced.dropped,
            vec![
                "SSL key password",
                "SSL truststore password",
                "SSL keystore password"
            ]
        );
    }

    #[test]
    fn tls_settings_without_effect_are_warned_about() {
        let mut p = ClusterProfile::new("prod", "a:9092");
        assert!(tls_setting_warnings(&p).is_empty());
        p.ssl_ca_location = Some("/ca.pem".into());
        let w = tls_setting_warnings(&p);
        assert_eq!(w.len(), 1);
        assert!(
            w[0].starts_with("ssl_ca_location is ignored: security protocol PLAINTEXT"),
            "{w:?}"
        );
        p.ssl_ca_location = None;
        p.ssl_truststore_location = Some(store_fixture("truststore.jks"));
        p.ssl_keystore_location = Some(store_fixture("keystore.p12"));
        p.ssl_key_password = Some("hunter2-key".into());
        p.security_protocol = SecurityProtocol::SaslPlaintext;
        let w = tls_setting_warnings(&p);
        assert_eq!(w.len(), 2, "{w:?}");
        assert!(
            w[0].starts_with(
                "ssl_key_password, ssl_truststore_location, ssl_keystore_location are ignored: \
                 security protocol SASL_PLAINTEXT"
            ),
            "{w:?}"
        );
        assert!(w[1].contains("PKCS#12 keystore"), "{w:?}");
        assert!(!w.join(" ").contains("hunter2"), "{w:?}");
        // With TLS only the PKCS#12 key password remains.
        p.security_protocol = SecurityProtocol::Ssl;
        assert_eq!(tls_setting_warnings(&p).len(), 1);
        // A JKS keystore uses the key password.
        p.ssl_keystore_location = Some(store_fixture("keystore.jks"));
        assert!(tls_setting_warnings(&p).is_empty());
        p.security_protocol = SecurityProtocol::SaslSsl;
        assert!(tls_setting_warnings(&p).is_empty());
        // Truststore errors name a truststore.
        p.ssl_truststore_password = Some("wrong".into());
        let reports = java_store_reports(&p);
        let err = reports[0].lines(0).join(" ");
        assert!(err.contains("Truststore '"), "{err}");
    }

    #[test]
    fn store_reports_list_entries_without_secrets() {
        let mut p = ClusterProfile::new("prod", "a:9093");
        p.ssl_truststore_location = Some(store_fixture("truststore.p12"));
        p.ssl_truststore_password = Some("trust-secret".into());
        p.ssl_keystore_location = Some(store_fixture("keystore.jks"));
        p.ssl_keystore_password = Some("store-secret".into());
        p.ssl_key_password = Some("key-secret".into());
        let reports = java_store_reports(&p);
        assert_eq!(reports.len(), 2);
        let now = 1_800_000_000;
        let trust = reports[0].lines(now);
        assert_eq!(trust.len(), 1);
        assert!(
            trust[0]
                .starts_with("PKCS12 ca (trusted certificate): CN=Ferrika Test CA · valid until "),
            "{trust:?}"
        );
        let key = reports[1].lines(now);
        assert!(
            key[0].starts_with("JKS client (private key, chain of 2): CN=ferrika-client"),
            "{key:?}"
        );
        assert!(reports[1].lines(i64::MAX)[0].contains("EXPIRED"));
        let json = reports[1].to_json(now);
        assert_eq!(json["role"], "keystore");
        assert_eq!(json["format"], "JKS");
        assert_eq!(json["entries"][0]["alias"], "client");
        assert_eq!(json["entries"][0]["type"], "private_key");
        assert_eq!(json["entries"][0]["expired"], false);
        assert_eq!(json["entries"].as_array().unwrap().len(), 1);
        let text = format!("{json} {trust:?} {key:?}");
        assert!(!text.contains("secret"), "{text}");

        // A wrong password is reported, not echoed.
        p.ssl_key_password = Some("wrong-key-pw".into());
        let reports = java_store_reports(&p);
        let err = reports[1].lines(now).join(" ");
        assert!(err.contains("wrong key password"), "{err}");
        assert!(!err.contains("wrong-key-pw"), "{err}");
        assert!(reports[1].to_json(now)["error"].is_string());
    }

    #[test]
    fn debug_output_redacts_the_password_and_client_secret() {
        let cli = <crate::cli::app::Cli as clap::Parser>::try_parse_from([
            "ferrika",
            "profile",
            "add",
            "prod",
            "-b",
            "kafka:9092",
            "--sasl-username",
            "alice",
            "--sasl-password",
            "hunter2-pw",
            "--oauth-client-secret",
            "s3cret-oauth",
            "--schema-registry",
            "https://KEY:url-secret@registry.example.com",
        ])
        .unwrap();
        let shown = format!("{cli:?}");
        assert!(shown.contains("alice"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
        assert!(!shown.contains("hunter2-pw"), "{shown}");
        assert!(!shown.contains("s3cret-oauth"), "{shown}");
        assert!(shown.contains("registry.example.com"), "{shown}");
        assert!(!shown.contains("url-secret"), "{shown}");
    }

    #[test]
    fn registry_credentials_go_into_the_url() {
        assert_eq!(
            registry_url(
                Some("https://psrc.example.com".into()),
                Some("KEY"),
                Some("s/e@c")
            )
            .unwrap()
            .as_deref(),
            Some("https://KEY:s%2Fe%40c@psrc.example.com")
        );
        assert_eq!(
            registry_url(Some("http://sr:8081".into()), None, None).unwrap(),
            Some("http://sr:8081".to_string())
        );
        assert_eq!(registry_url(None, None, None).unwrap(), None);
        // A user without a password, or a URL that already has credentials.
        assert!(registry_url(Some("https://sr".into()), Some("KEY"), None).is_err());
        assert!(registry_url(Some("https://A:B@sr".into()), Some("KEY"), Some("S")).is_err());
    }

    #[test]
    fn preset_and_registry_flags_parse() {
        use clap::Parser;

        #[derive(Parser, Debug)]
        struct Wrapper {
            #[command(subcommand)]
            cmd: ProfileSubcommands,
        }
        let parsed = Wrapper::parse_from([
            "profile",
            "add",
            "cc",
            "-b",
            "pkc-1.us-east-1.aws.confluent.cloud:9092",
            "--preset",
            "confluent-cloud",
            "--sasl-username",
            "KEY",
            "--sasl-password-stdin",
            "--schema-registry",
            "https://psrc-1.us-east-1.aws.confluent.cloud",
            "--schema-registry-user",
            "SRKEY",
            "--schema-registry-password-stdin",
        ]);
        let ProfileSubcommands::Add(args) = parsed.cmd else {
            panic!("expected add");
        };
        assert_eq!(args.preset.as_deref(), Some("confluent-cloud"));
        assert_eq!(args.security_protocol, None);
        assert!(args.schema_registry_password_stdin);
        // A registry user needs the registry URL.
        assert!(Wrapper::try_parse_from([
            "profile",
            "add",
            "x",
            "-b",
            "b:1",
            "--schema-registry-user",
            "K",
        ])
        .is_err());
        // The registry password is redacted in Debug output.
        let parsed = Wrapper::parse_from([
            "profile",
            "add",
            "x",
            "-b",
            "b:1",
            "--schema-registry",
            "https://sr",
            "--schema-registry-user",
            "K",
            "--schema-registry-password",
            "sr-hunter2",
        ]);
        let shown = format!("{parsed:?}");
        assert!(!shown.contains("sr-hunter2"), "{shown}");
    }

    #[test]
    fn test_parse_security_protocols() {
        assert_eq!(
            parse_security_protocol("plaintext").unwrap(),
            SecurityProtocol::Plaintext
        );
        assert_eq!(
            parse_security_protocol("sasl_ssl").unwrap(),
            SecurityProtocol::SaslSsl
        );
        assert_eq!(
            parse_security_protocol("SASL-SSL").unwrap(),
            SecurityProtocol::SaslSsl
        );
        assert!(parse_security_protocol("unknown").is_err());
    }

    #[test]
    fn test_parse_sasl_mechanisms() {
        assert_eq!(parse_mechanism("plain").unwrap().0, SaslMechanism::Plain);
        assert_eq!(
            parse_mechanism("scram-sha-256").unwrap().0,
            SaslMechanism::ScramSha256
        );
        assert!(parse_mechanism("kerberos_custom").is_err());
        assert_eq!(
            parse_mechanism("aws-msk-iam").unwrap(),
            (SaslMechanism::Oauthbearer, Some(OAuthMethod::AwsMskIam))
        );
        assert_eq!(
            parse_mechanism("oauthbearer").unwrap(),
            (SaslMechanism::Oauthbearer, Some(OAuthMethod::Oidc))
        );
    }

    #[test]
    fn test_oauth_options_are_applied_and_checked() {
        let oidc = OAuthArgs {
            oauth_token_endpoint: Some("https://idp/token".into()),
            oauth_client_id: Some("svc".into()),
            oauth_client_secret: Some("sec".into()),
            oauth_client_auth: Some("post".into()),
            oauth_extensions: Some("logicalCluster=lkc-1".into()),
            ..Default::default()
        };
        let mut p = ClusterProfile::new("cc", "b:9093");
        p.security_protocol = SecurityProtocol::SaslSsl;
        p.sasl_mechanism = Some(SaslMechanism::Oauthbearer);
        apply_oauth(&mut p, Some(OAuthMethod::Oidc), oidc.clone()).unwrap();
        assert_eq!(p.oauth_client_auth, Some(OAuthClientAuth::Post));
        assert_eq!(p.oauth_extensions.len(), 1);

        // Missing secret.
        let mut p2 = p.clone();
        let partial = OAuthArgs {
            oauth_client_secret: None,
            ..oidc.clone()
        };
        let err = apply_oauth(&mut p2, Some(OAuthMethod::Oidc), partial).unwrap_err();
        assert!(err.to_string().contains("oauth_client_secret"), "{err}");

        // Not a SASL protocol.
        let mut p3 = p.clone();
        p3.security_protocol = SecurityProtocol::Plaintext;
        assert!(apply_oauth(&mut p3, Some(OAuthMethod::Oidc), oidc.clone()).is_err());

        // OAuth options without the mechanism.
        let mut plain = ClusterProfile::new("p", "b:9092");
        assert!(apply_oauth(&mut plain, None, oidc).is_err());
        assert!(apply_oauth(&mut plain, None, OAuthArgs::default()).is_ok());

        // MSK IAM needs nothing else.
        let mut msk = p.clone();
        apply_oauth(
            &mut msk,
            Some(OAuthMethod::AwsMskIam),
            OAuthArgs {
                aws_profile: Some("prod".into()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(msk.uses_msk_iam());
        assert_eq!(msk.oauth_client_secret, None);
    }

    #[test]
    fn test_oauth_flags_parse() {
        use clap::Parser;

        #[derive(Parser, Debug)]
        struct Wrapper {
            #[command(subcommand)]
            cmd: ProfileSubcommands,
        }
        let parsed = Wrapper::parse_from([
            "profile",
            "add",
            "msk",
            "-b",
            "b-1.x.c2.kafka.us-east-1.amazonaws.com:9098",
            "--security-protocol",
            "sasl_ssl",
            "--sasl-mechanism",
            "aws-msk-iam",
            "--aws-profile",
            "prod",
            "--aws-region",
            "us-east-1",
        ]);
        let ProfileSubcommands::Add(args) = parsed.cmd else {
            panic!("expected add");
        };
        assert_eq!(args.oauth.aws_profile.as_deref(), Some("prod"));
        assert!(Wrapper::try_parse_from([
            "profile",
            "add",
            "x",
            "-b",
            "b:1",
            "--oauth-client-secret",
            "a",
            "--oauth-client-secret-stdin",
        ])
        .is_err());
    }

    #[test]
    fn test_profile_args_parsing() {
        use clap::Parser;

        #[derive(Parser, Debug)]
        struct Wrapper {
            #[command(subcommand)]
            cmd: ProfileSubcommands,
        }

        let parsed = Wrapper::parse_from(["profile", "list"]);
        assert_eq!(parsed.cmd, ProfileSubcommands::List);

        let parsed = Wrapper::parse_from(["profile", "use", "prod"]);
        assert_eq!(
            parsed.cmd,
            ProfileSubcommands::Use {
                name: "prod".to_string()
            }
        );

        let parsed = Wrapper::parse_from([
            "profile",
            "add",
            "staging",
            "-b",
            "staging:9092",
            "--set-active",
        ]);
        match parsed.cmd {
            ProfileSubcommands::Add(add_args) => {
                assert_eq!(add_args.name, "staging");
                assert_eq!(add_args.bootstrap_servers, "staging:9092");
                assert!(add_args.set_active);
            }
            _ => panic!("Expected ProfileSubcommands::Add"),
        }
    }

    #[test]
    fn partitioner_options_parse_and_unknown_names_are_refused() {
        use clap::Parser;

        #[derive(Parser, Debug)]
        struct Wrapper {
            #[command(subcommand)]
            cmd: ProfileSubcommands,
        }

        let parsed = Wrapper::parse_from([
            "profile",
            "add",
            "java",
            "-b",
            "j:9092",
            "--partitioner",
            "murmur2_random",
        ]);
        match parsed.cmd {
            ProfileSubcommands::Add(add_args) => {
                assert_eq!(add_args.partitioner, Some(Partitioner::Murmur2Random));
            }
            _ => panic!("Expected ProfileSubcommands::Add"),
        }
        let parsed = Wrapper::parse_from(["profile", "add", "plain", "-b", "p:9092"]);
        match parsed.cmd {
            ProfileSubcommands::Add(add_args) => assert_eq!(add_args.partitioner, None),
            _ => panic!("Expected ProfileSubcommands::Add"),
        }

        assert_eq!(
            Wrapper::parse_from(["profile", "partitioner", "java", "murmur2"]).cmd,
            ProfileSubcommands::Partitioner {
                name: "java".into(),
                partitioner: Some(Partitioner::Murmur2),
                unset: false,
            }
        );
        assert_eq!(
            Wrapper::parse_from(["profile", "partitioner", "java", "--unset"]).cmd,
            ProfileSubcommands::Partitioner {
                name: "java".into(),
                partitioner: None,
                unset: true,
            }
        );
        for bad in [
            vec!["profile", "partitioner", "java"],
            vec!["profile", "partitioner", "java", "murmur2", "--unset"],
            vec!["profile", "partitioner", "java", "java_murmur"],
            vec![
                "profile",
                "add",
                "x",
                "-b",
                "x:9092",
                "--partitioner",
                "crc",
            ],
        ] {
            assert!(Wrapper::try_parse_from(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn partitioner_is_set_shown_and_named_when_an_update_drops_it() {
        let mut store = ProfileStore::default();
        store.add(ClusterProfile::new("java", "j:9092"), true);
        set_partitioner(&mut store, "java", Some(Partitioner::Murmur2Random)).unwrap();
        assert_eq!(
            store.get("java").unwrap().partitioner,
            Some(Partitioner::Murmur2Random)
        );
        assert!(set_partitioner(&mut store, "nope", None).is_err());

        assert_eq!(
            partitioner_row(None, None),
            "consistent_random (librdkafka default)"
        );
        assert_eq!(
            partitioner_row(None, Some(Partitioner::Murmur2Random)),
            "murmur2_random"
        );
        assert_eq!(
            partitioner_row(Some(Partitioner::Fnv1a), Some(Partitioner::Murmur2Random)),
            "fnv1a (--partitioner)"
        );
        assert_eq!(effective_partitioner(None), "consistent_random");

        let old = store.get("java").unwrap().clone();
        let mut new = ClusterProfile::new("java", "j:9092");
        assert_eq!(carry_over(&old, &mut new).dropped, vec!["partitioner"]);
        set_partitioner(&mut store, "java", None).unwrap();
        assert_eq!(store.get("java").unwrap().partitioner, None);
    }
}
