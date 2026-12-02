# Ferrika command reference

Examples for the `ferrika` command line, grouped by task. Run
`ferrika <command> --help` for the full list of options of any command. The
global options `-p/--profile`, `-b/--bootstrap-servers`, `-f/--format`,
`--timeout` and `--partitioner` go before the subcommand; some subcommands reuse `-b` or `-p` for
their own flags (`consume -b` reads from the beginning, `consume -p` picks a
partition).

### JSON output

With `-f json` (`--format json`) every command prints one JSON document on
stdout, also after a change (`topics delete`, `connect pause`, `profile use`,
`schema register`, ...), and writes notes, progress and errors to stderr.
A failed command prints its error on stderr and exits non-zero. Exceptions:

| Command | Under `-f json` |
| --- | --- |
| `consume` | JSON Lines: one object per record |
| `transform` | a dry run streams the preview records as JSON Lines (summary on stderr); `--execute` prints one summary |
| `health --watch` | JSON Lines: one object per finding that appears or clears (`time`, `event`, `severity`, `message`, `target`) |
| `monitor lag/brokers --watch` | refused: `--watch` redraws a terminal view; run without it for one snapshot |
| `monitor export` | prints its URLs as one JSON object, then serves Prometheus metrics |
| `crypto mask` | the masked records themselves, one per line |
| `mcp` | stdout carries the MCP protocol |
| `completions` | a shell script |

## Commands

### 1. Multi-Cluster Profiles (`ferrika profile`)
```bash
# List all configured cluster profiles
ferrika profile list

# Add a new cluster profile
ferrika profile add staging -b "staging-kafka.corp:9092" --security-protocol plaintext
ferrika profile add prod -b "prod-kafka.corp:9093" --security-protocol sasl_ssl --sasl-mechanism PLAIN --sasl-username admin

# Switch active default cluster
ferrika profile use staging

# Show profile details
ferrika profile show staging

# Presets for Kafka-compatible services fill in the security protocol and SASL
# mechanism (confluent-cloud, msk-iam, msk-scram, redpanda-cloud, warpstream,
# automq); explicit flags win. See docs/COMPATIBILITY.md
echo "$API_SECRET" | ferrika profile add cc -b "pkc-xxxx.confluent.cloud:9092" \
  --preset confluent-cloud --sasl-username "$API_KEY" --sasl-password-stdin

# Import a Kafka client .properties file (e.g. the one Confluent Cloud gives you)
ferrika profile import cloud -f client.properties --use

# Import the connections of another tool (see "Importing from other tools")
ferrika profile import --from kaf --dry-run          # reads ~/.kaf/config
ferrika profile import --from akhq application.yml --prefix akhq- --only prod,staging
ferrika profile import --from properties a.properties b.properties
pbpaste | ferrika profile import --from properties -  # pasted properties / JAAS text

# Use a specific profile for any command with -p
ferrika -p prod topics list

# Decode Avro and Protobuf payloads (Confluent wire format) in `consume -D`
ferrika profile add prod -b "prod-kafka.corp:9093" --schema-registry http://schema-registry.corp:8081
ferrika -p prod consume orders -D --pretty-json
# HTTPS registries (e.g. Confluent Cloud) take the API key in the URL
ferrika profile add cloud -b "pkc-xxxx.confluent.cloud:9092"   --schema-registry "https://KEY:SECRET@psrc-xxxx.confluent.cloud"
# or as a user and a password from stdin (kept out of the process list)
echo "$SR_SECRET" | ferrika profile add cloud -b "pkc-xxxx.confluent.cloud:9092" \
  --schema-registry https://psrc-xxxx.confluent.cloud \
  --schema-registry-user "$SR_KEY" --schema-registry-password-stdin
# Serialize JSON with the latest schema of orders-value and produce it
ferrika -p prod produce orders --schema -m '{"id": 1, "note": null}'

# SASL OAUTHBEARER with OIDC client credentials (secret from stdin)
echo "$CLIENT_SECRET" | ferrika profile add cloud -b "pkc-xxxx.confluent.cloud:9092" \
  --security-protocol sasl_ssl --sasl-mechanism oauthbearer \
  --oauth-token-endpoint https://idp.example.com/oauth2/token \
  --oauth-client-id kafka-cli --oauth-client-secret-stdin \
  --oauth-scope kafka --oauth-extensions logicalCluster=lkc-xxxx,identityPoolId=pool-xxxx
# The token endpoint must be https://; plain http is accepted only for
# localhost, 127.0.0.1 and ::1 (the client secret would otherwise cross the
# network unencrypted).
# AWS MSK IAM (credentials from AWS_* variables, ~/.aws or credential_process)
ferrika profile add msk -b "b-1.demo.abc123.c2.kafka.us-east-1.amazonaws.com:9098" \
  --security-protocol sasl_ssl --sasl-mechanism aws-msk-iam --aws-profile prod

# TLS with Java keystores (JKS or PKCS#12) instead of PEM files; the
# passwords come from stdin, one per line: truststore, keystore, key
printf '%s
' "$TRUST_PW" "$STORE_PW" "$KEY_PW" | ferrika profile add prod -b kafka.prod:9093   --security-protocol ssl   --ssl-truststore-location /etc/kafka/client.truststore.jks --ssl-truststore-password-stdin   --ssl-keystore-location /etc/kafka/client.keystore.jks --ssl-keystore-password-stdin   --ssl-key-password-stdin
ferrika profile show prod   # lists the stores' entries: alias, subject, expiry

# Guard a production cluster: commands that change it
# (create/delete/purge topics, produce, offset resets, ACL changes, ...) are refused
ferrika profile read-only prod
ferrika profile read-only prod --off

# Place keyed records on the partitions a Java producer picks (murmur2)
ferrika profile add prod -b kafka.prod:9092 --partitioner murmur2_random
ferrika profile partitioner prod murmur2_random
ferrika profile partitioner prod --unset
ferrika --partitioner murmur2_random produce orders -k order-17 -m '{"id":17}'
```

#### Importing from other tools

`ferrika profile import --from KIND [PATH...]` reads another tool's
connection settings and creates one profile per connection. Nothing is
written to the source file. Without PATH it reads the tool's usual file:

| KIND | Reads | Default location |
| --- | --- | --- |
| `properties` | Java client `.properties` (also librdkafka keys); several files at once, `-` for pasted text; one profile per file, named after it (`pasted` for stdin) | none |
| `kcat` | kcat / kafkacat configuration (librdkafka properties) | `$KCAT_CONFIG`, `~/.config/kcat.conf`, `~/.config/kafkacat.conf` |
| `kaf` | `clusters:` with brokers, `SASL`, `TLS`, Schema Registry; `current-cluster` is what `--use` activates | `~/.kaf/config` |
| `kafka-king` | `connects:` (Go field names such as `bootstrapservers` or JSON tags such as `bootstrap_servers`); its one Schema Registry goes into every profile | `~/.kafka-king/config.yaml` |
| `akhq` | `akhq.connections.<name>`: `properties`, `schema-registry`, `connect`, `ksqldb` | none (`application.yml` where AKHQ runs) |
| `kafbat` | Kafbat UI `kafka.clusters[]` (`readOnly` becomes a read-only profile), or `KAFKA_CLUSTERS_<n>_*` variables from an `.env` file or a docker-compose `environment:` block | none |

Options: `--only NAME,...` (names in the source), `--prefix TEXT`,
`--dry-run` (show the table, save nothing), `--overwrite` (replace profiles
with the same name; a read-only profile stays read-only) or
`--skip-existing`, `--use`, `--json` (or `-f json` before the command) and
`--expand-env`. Without `--overwrite` or `--skip-existing`, a name that
exists already stops the import before anything is saved.

Secrets are never printed: the table shows `(set)` for a profile that
carries one, and they are saved like other profile secrets (OS credential
store, or the file with `FERRIKA_SECRET_STORE=file`). A secret that is
empty, masked (`****`) or a `${VAR}` placeholder (AKHQ and Kafbat UI
configurations often take them from the environment) is listed as missing;
`--expand-env` resolves `${VAR}` and `${VAR:default}` from Ferrika's own
environment instead. Settings a profile cannot hold become warnings and
the profile is still created: Kerberos (GSSAPI), SSH tunnels, Java key and
trust stores of Schema Registry, Connect or ksqlDB servers (JKS/PKCS12;
export them to PEM; the cluster's own stores are taken over, see Java
keystores below), turned-off host name or
certificate verification, fixed OAuth tokens, non-Confluent Schema
Registries, and the second and later Connect, ksqlDB or Schema Registry
URLs (the first is taken). Broker names that look container-internal
(`kafka:29092`) in AKHQ and Kafbat UI files are flagged. Input files are
limited to 1 MiB. A PATH starting with `~` is read from the home folder
(`USERPROFILE` on Windows), also when the shell leaves `~` as it is.

`sasl.jaas.config` is read as the Java client reads it: `//` and `/* */`
comments are skipped, values may be double-quoted or single-quoted (with
`\"`, `\\`, `\n` and octal escapes) or bare, a repeated option keeps its
last value, and option names must match whole (`password` does not match
`truststorepassword`). A pasted JAAS file uses its `KafkaClient` section.
Kafka clients take one login module; with several, the first is read and a
warning says so. SASL settings with `security.protocol` PLAINTEXT or SSL
(where clients ignore them) are warned about too. Without `sasl.mechanism`, the login module
decides: `PlainLoginModule` is PLAIN, `ScramLoginModule` SCRAM-SHA-512 (with
a warning), `OAuthBearerLoginModule` OAUTHBEARER.

#### Partitioner

A record with a key and no explicit partition goes to a partition chosen by
hashing the key. librdkafka, which Ferrika's producers use, hashes with CRC32
by default (`consistent_random`); the Java client hashes with murmur2. So the
same key can land on a different partition when Ferrika writes it than when a
Java application does. When Ferrika and Java producers write to one topic
(`produce`, `restore`, `mirror`, `transform`, `dlq redrive`, `generate`,
`bench produce`, `probe` and the MCP write tools), records of one key are then
split across two partitions and lose their per-key order, and consumers that
rely on key placement (Kafka Streams, compacted topics keyed by entity) see
them on the wrong partition.

`--partitioner murmur2_random` makes Ferrika hash keys like the Java client;
records without a key still go to a random partition. Set it per profile with
`profile add --partitioner` or `profile partitioner <name> <partitioner>`,
or per run with the global `--partitioner` option, which wins over the
profile (for `mirror` and `transform` it applies to both clusters' profiles).
Without either, librdkafka's default applies, as in earlier versions.
`profile show` prints the partitioner a profile's producers use. The values
are librdkafka's: `consistent_random` (default), `murmur2_random`, `murmur2`,
`consistent`, `fnv1a`, `fnv1a_random` and `random`. A record with an explicit
partition (`produce -p`) is not affected. The default is planned to become
`murmur2_random` in 0.3.

OAUTHBEARER tokens are fetched by Ferrika and shared by every client in the
process: OIDC tokens with the client credentials grant (`client_secret_basic`,
or `--oauth-client-auth post`), MSK IAM tokens signed locally with SigV4.
librdkafka clients get each token through `rd_kafka_oauthbearer_set_token`
and a background thread replaces it at 80% of its lifetime. Producing,
consuming and metadata need the `--features ssl` build (librdkafka enables
OAUTHBEARER only with OpenSSL); the native admin requests (ACLs, quotas,
config edits) support OAUTHBEARER in every build. MSK IAM reads credentials
from `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`, the
shared `credentials`/`config` files (`--aws-profile` or `AWS_PROFILE`) and
`credential_process`; SSO and assume-role profiles work through
`credential_process = aws configure export-credentials --profile <name> --format process`.
The region comes from `--aws-region`, `AWS_REGION` or the MSK host name.
`profile import` maps `sasl.oauthbearer.*`, `OAuthBearerLoginModule` and
`AWS_MSK_IAM`/`IAMLoginModule` settings.

#### Java keystores

`--ssl-truststore-location` and `--ssl-keystore-location` take the
truststore and keystore files Java clients use (`ssl.truststore.*`,
`ssl.keystore.*`), in JKS or PKCS#12 format (detected from the file), in
place of the PEM files of `--ssl-ca-location`, `--ssl-certificate-location`
and `--ssl-key-location`. Ferrika reads them when a client starts, checks the
store's integrity with its password, decrypts the key in memory and hands
the certificates and key to librdkafka as PEM text (`ssl.ca.pem`,
`ssl.certificate.pem`, `ssl.key.pem`) and to the native admin requests;
nothing is written to disk. A JKS truststore can be read without a password
(as in Java, its integrity is then not checked). A keystore must hold exactly
one private key entry. `--ssl-key-password` is the key entry's password when
it differs from the keystore password (JKS; PKCS#12 keys use the store
password). JCEKS, BCFKS and PEM-in-properties stores are not supported.
Producing and consuming over TLS need the `--features ssl` build, as with
PEM files. `profile add` and `profile show` read the stores and list each
entry (alias, type, subject, expiry), or say why a store cannot be used
(missing file, wrong password, no key); `profile show -f json` has them under
`java_stores`. Both also warn (`warnings` in JSON) about TLS settings that
have no effect: TLS files or stores on a profile whose security protocol is
`plaintext` or `sasl_plaintext`, and `--ssl-key-password` with a PKCS#12
keystore. `profile import` takes `ssl.truststore.*` and `ssl.keystore.*`
from a Java client `.properties` file. The ksqlDB server's TLS settings
(`--ksql-ca-location`, ...) stay PEM files.

Profile passwords (SASL, SSL key, truststore and keystore, OAuth client secret, and the password part of a Schema Registry
or Connect URL) are saved in the OS credential store (Windows Credential
Manager, macOS Keychain, Linux Secret Service), not in `profiles.json`. Set `FERRIKA_SECRET_STORE=file` to keep them in the file,
for example on a headless Linux host without a Secret Service. Existing
plain-text passwords move to the store the next time the profiles are saved,
or at once with `ferrika profile secure`.

Entries are per config directory: under the service `ferrika`, a profile in
the default directory (`~/.ferrika`) uses the account `<profile>/<field>`
(upper-case letters marked with `^`, so `Prod` is `^prod`), and a profile in
another directory (`FERRIKA_CONFIG_DIR`, or the folder of
`FERRIKA_CONFIG_PATH`) uses `<profile>/<field>@<hash>`, where `<hash>` is the
first 16 hex digits of the SHA-256 of the directory's absolute, canonical
path (on Windows without the `\\?\` prefix, with `\` separators, in lower case). So a
test directory with a `prod` profile never overwrites the password of `prod`
in `~/.ferrika`. When a profile in another directory has no entry of its own
yet (saved by Ferrika 0.1), Ferrika reads `<profile>/<field>`
once and copies it to the directory's own account; the old entry stays.

### Health checks (`ferrika health`)

The cluster health checks, for scripts and CI:
offline brokers, leaderless and under-replicated partitions, uneven
leadership, idle groups with lag, topics without redundancy.

```bash
ferrika health                    # exits non-zero on a critical finding
ferrika health --fail-on warning  # stricter gate
ferrika -f json health --fail-on never

# Alerting: check every 60 s, print and post only what appears or clears
ferrika -p prod health --watch 60 --webhook https://hooks.slack.com/services/...
```

`--webhook` posts JSON with a `text` field (Slack, Microsoft Teams and
Mattermost incoming webhooks) plus the findings as `new` and `cleared`.
`--min-severity` (default `warning`) sets what is reported. Changing counts
in a finding (lag, records behind) do not count as a new finding, and an
unreachable cluster is reported as a critical finding.

When part of the cluster cannot be read (the consumer group list, committed
offsets or partition end offsets), the check is incomplete: each such part
is a warning finding starting with `Incomplete check:` (in `--json` too), so
"no groups" is never reported for a group list that failed. Exit status:
1 when a finding is at or above `--fail-on` (or on an error), 3 when none
is but the check was incomplete, 0 otherwise. `--fail-on never` exits 0 in
both cases.

### Config check (`ferrika lint`)

Where `health` looks at the cluster's state, `lint` looks at its settings:
topic, broker and consumer group configs that are risky or inconsistent, each
with a fixed rule id, a severity and a fix. `ferrika lint rules` lists the
catalog (T001-T014 topics, B001-B007 brokers, G001-G003 groups), for example
replication 1 (T001), `min.insync.replicas` above or equal to the replication
factor (T002, T003), unclean leader election (T005, B001), a dead letter
topic that keeps records for less time than its source (T013), partitions off
their preferred leader (T014), keys that differ between brokers (B006) and
groups whose committed offsets are older than the log (G001).

```bash
ferrika -p prod lint                      # findings, graded for production
ferrika lint --topic 'orders-*' --skip T007
ferrika lint --fail-on warning            # CI gate (default: never fails)
ferrika lint --fix --dry-run              # brokers validate the changes; nothing changes
ferrika lint --fix                        # apply the auto fixes after one confirmation
ferrika lint --fix --rule T001            # also the guided fix of T001 (copies data)
```

Fixes come in three classes. **auto** fixes are reversible dynamic config
changes and leader elections; `--fix` applies them. **guided** fixes move
data, change client behaviour or cannot be undone (replication, raising
`min.insync.replicas`, adding partitions, deleting a group); they run only
when their rule is named with `--rule` and are confirmed one by one, and
deleting a group asks for its name even with `--yes`. **manual** fixes
(static `server.properties` keys, business decisions such as retention)
are only explained. Before each fix the cluster is read again; a finding
that changed since the lint is skipped. Each fix goes through the company
policy and the read-only profile check as its own category (see
[POLICY.md](POLICY.md#what-is-enforced-where)) and is written to the
audit log. Each applied fix is recorded in the history with the state it
replaced, so `ferrika history` lists it and `ferrika undo` reverts it like
any other change (a `--dry-run` records nothing); the previous config
values also go to `~/.ferrika/lint/<time>.json`.

`--env auto` (the default) grades for production when the profile is
read-only, a policy read-only rule matches it, or its name or description has
the word `prod`, `prd` or `live`; the first output line says which. Resources
that could not be read (no `DESCRIBE_CONFIGS` permission) are always listed
and never fail the run.

### Incident report (`ferrika report`)

One Markdown (or JSON) document for the active cluster: header (profile,
bootstrap without credentials, time, version, policy), health checks,
consumer lag, lag trend and the audit timeline. No record contents; audit
text is PII-masked.

```bash
ferrika -p prod report --since 30m -o incident.md       # audit timeline of the last 30 min
ferrika report --samples 6 --interval 10 > lag-trend.md # sample lag for a minute
ferrika report --format json
```

Ferrika keeps no lag history, so the trend covers lag sampled during the run;
one sample is reported as a snapshot.

### AI assistants (`ferrika mcp`)

`ferrika mcp` is a [Model Context Protocol](https://modelcontextprotocol.io)
server on stdin/stdout. By default it gives an assistant read-only tools for
the profile it starts with: `cluster_health`, `config_lint` (the `ferrika lint`
findings, with the command for each fix), `list_brokers`, `list_topics`,
`describe_topic`, `list_consumer_groups`, `consumer_group_lag`,
`message_histogram` (records per time bucket from offsets), `schema_fields`
(the field paths of a topic's Schema Registry schema, ready for a `where`
filter; `topic` with `key` for the key subject, or `subject`, and `version`
for an older one; needs the profile's registry URL and reads no records, so
it is offered under `export: forbidden` too),
`peek_messages`, `transform_preview` and `infer_schema` (a JSON Schema, Avro
or Protobuf schema inferred from a sample of a topic's JSON records, as
`ferrika schema infer` writes it, with its report; it registers nothing,
passes the export gate like `peek_messages` and refuses `enums` while the
policy enforces masking). None of them changes the cluster.
`peek_messages` reads without a consumer group and masks emails, card
numbers and tokens unless `mask_pii` is false. It decodes records through
the profile's Schema Registry, and Protobuf records of topics the profile's
`protobuf` rules map to local types (`ferrika profile protobuf`). A broken `profiles.json` or
an unknown `-p` profile stops the server at start instead of falling back to
another cluster.

`transform_preview` shows what `ferrika transform` (see
[Stream transform](#stream-transform-ferrika-transform)) would write:
`topic`, `steps` as one-key objects in the order they apply
(`[{"filter": "$.amount > 100"}, {"drop": "user.email"}, {"rename":
"old=new"}, {"set": "env=\"staging\""}, {"rekey": "user.id"}, {"mask":
"partial"}, {"sample": 10}]`), a start (`from_beginning`, the default, or
`from_timestamp`: ISO 8601, epoch ms or a time ago such as `2h`), and
`max_records` (10, at most 50), `scan_limit` (5,000, at most 100,000),
`partition` and `decode_wire_format`. It reads up to the end each partition
has when it starts, without a consumer group, and returns the transformed
records (key and value text masked unless `mask_pii` is false, header names
only) with the counts read, kept, filtered, sampled out and not JSON. When
the policy enforces masking a mask step is put first, so the other steps
see only masked data. Like `peek_messages` it passes the export gate.

Kafka Connect: `connect_list` lists the connectors of the Connect cluster
of the profile the server runs with (`connect_url`; a URL cannot be passed)
with their type, state, class, tasks and the start of failure traces
(optional `filter`, a name substring), and `connect_status` shows one
connector (`name`): state, tasks with traces, config with secret values
masked, and offsets (Kafka Connect 3.5+; `offsets_error` says why when the
worker cannot show them), and `connect_topics` lists the topics one connector
(`name`) has used (KIP-558). Changing connectors is left to the CLI.

RabbitMQ (preview): `rabbit_queues`, `rabbit_exchanges` and
`rabbit_bindings` list a virtual host through the management API, for the
RabbitMQ profile named by `profile` (default: the active one, see
[RabbitMQ](#rabbitmq-ferrika-rabbit-preview)), with optional `vhost` and
`filter` (a case-insensitive name substring, or a regular expression with
`regex: true`; the broker filters and pages queues and exchanges, at most
500 entries come back, `count` is every match and `truncated` says when
there are more). They read no message bodies and take no
URL, so a profile's stored password only goes to that profile's broker.
Peeking at a queue and DLQ inspect/redrive are write tools (below): a
RabbitMQ peek takes messages and requeues them.

ksqlDB (preview): `ksql_list` (`kind`: `streams`, `tables`, `queries` or
`topics`, optional `filter`) and `ksql_describe` (`name`, `extended`) show
metadata of the ksqlDB server of the profile the server starts with (its
`ksql_url`, see [ksqlDB](#ksqldb-ferrika-ksql-preview)); there is no URL
argument. `ksql_query` runs one `SELECT` (`sql`) and returns up to `limit`
rows (20, at most 100) with the column names and types: a pull query what
the server has now, a push query (`EMIT CHANGES`) until `limit` rows or
`timeout_secs` (5, at most 30; `from_beginning` reads the source from its
earliest records), after which the query is closed on the server. Rows are
PII-masked unless `mask_pii` is false (always under enforced masking), and
like `peek_messages` it passes the export gate and is hidden under
`export: forbidden`. Statements that change ksqlDB are refused there; they
go through the write tool `ksql_exec` (below).

```bash
# Claude Code
claude mcp add ferrika-prod -- ferrika -p prod mcp
```

```json
// Claude Desktop and other clients: mcpServers entry
{ "ferrika-prod": { "command": "ferrika", "args": ["-p", "prod", "mcp"] } }
```

#### Write tools (`--allow-write`)

`--allow-write` adds the write tools `produce_messages` (up to 100 UTF-8
records to an existing topic, values and keys optionally encoded with Schema Registry
subjects: `value_subject`, `key_subject`), `create_topic`, `alter_topic_config` (set or reset keys; others
stay), `reset_consumer_group_offsets` (the group must be Empty) and
`transform_execute`; `ksql_exec` (ksqlDB, preview; below); and four RabbitMQ
(preview) write tools on a RabbitMQ profile (`profile`, `vhost` arguments as
for the listings):

| Tool | What it does | Policy category |
|---|---|---|
| `rabbit_peek` | Reads up to 20 messages (`count`, default 5) at the head of `queue` and returns them; they are requeued and marked redelivered (a quorum queue with a delivery limit on RabbitMQ before 4.0 would count each read towards it; such queues are refused, the CLI's `--allow-delivery-count` is the opt-in). | `messages.peek`, export gate |
| `rabbit_dlq_inspect` | Reads up to 50 messages (default 20) of a dead-letter queue, groups them by `x-death` (source queue, reason, exchange, routing key) and returns a sample of 10; requeued like a peek. | `messages.peek`, export gate |
| `rabbit_publish` | Publishes one UTF-8 `body` to an existing `exchange` (`""` or `amq.default`: the default exchange, where `routing_key` names the queue) with optional `headers`, `content_type`, `persistent` (default true). A message no binding routes is an error (`unroutable`). | `produce` |
| `rabbit_dlq_redrive` | Moves up to `max` (at most 1,000) messages of a dead-letter queue to their original exchange and routing key from `x-death`, or to `to_exchange` / `routing_key`, over AMQP (publish with publisher confirms, then ack), stopping at the first failure. | `messages.move` + `produce` |

Bodies and header values are PII-masked unless `mask_pii` is false (always
under enforced masking); the plans show sizes, a short hash and header
names, never a body. No plan reads a message (a read requeues, which waits
for the confirmation like any change): the `rabbit_dlq_redrive` plan shows
the queue's message counts and dead-letter arguments, and says that each
message's destination comes from its `x-death` (or `to_exchange`) as it
moves; call `rabbit_dlq_inspect` first to see the origins. The execute
result counts the moved messages per destination. Message counts are not
bound by the confirmation token; the rest of the plan is. Each redriven
message counts against
`--max-produce-records` (charged at execute, the unmoved part given back),
as does each publish. The gates match the RabbitMQ profile name and the
management and AMQP `host:port`, like `ferrika rabbit`; a read-only
RabbitMQ profile refuses these tools, a read-only Kafka profile does not.
`--queues <glob>` limits the queues they read from, move out of or reach
through the default exchange, `--exchanges <glob>` the exchanges they
publish to (both repeatable; default: every queue, and every exchange but
`amq.rabbitmq.*`). With either set, a redrive must name `to_exchange`, since
each message's original exchange is only known as it moves.
`rabbit_dlq_redrive` needs a build with AMQP support (the `ferrika` CLI has
it).

`ksql_exec` (`sql`: a script of at most 50 statements, 64 KiB) runs
statements that change the ksqlDB server of the profile the server starts
with, as `ferrika ksql exec` does: in order, with `SET`/`UNSET`/`DEFINE`/
`UNDEFINE` applied to the statements after them, stopping at the first
failure (the statements before it stay done; the error lists each
statement's status). Queries are refused (use `ksql_query`), and so is a
script that changes nothing. Every write statement needs every category it
needs in the CLI (`ksql.create`, `ksql.drop`, `ksql.insert` and `produce`,
`ksql.terminate`, `ksql.alter`, plus `topics.create` for `CREATE ... AS
SELECT` or `PARTITIONS`, `topics.delete` for `DELETE TOPIC`, `connect.change`
for connectors, all of them for an unrecognised statement), checked against
the profile, the server's `host:port` and the cluster's brokers; one refusal
refuses the whole script before anything is sent (`policy.blocked` naming
that statement). The tool is left out of `tools/list` when the profile is
read-only or the policy refuses every `ksql.*` category. The plan lists each
statement by keywords and names only (never its literals), its access,
categories and the Kafka topic it creates, deletes or writes (from
`KAFKA_TOPIC`, an earlier `CREATE` in the script, or `DESCRIBE` on the
server), with warnings for persistent queries, `TERMINATE` and topic
deletion. Those topics must pass `--topics` and are never internal; with
`--topics` set, a statement whose topic cannot be named (a `CREATE ... AS
SELECT` without `KAFKA_TOPIC`, a connector, an unrecognised statement) is
refused. `DROP`, `DROP CONNECTOR` and `TERMINATE` make the plan destructive
(a person types the stream, table or query name back); `DROP ... DELETE
TOPIC` and unrecognised statements can only be confirmed by a person. Each
`INSERT ... VALUES` counts one record against `--max-produce-records`;
persistent queries are not counted. Each write is audited as `mcp
ksql_exec` with its summary and outcome (`ok: SUCCESS, query <id>`,
`failed: ksqlDB error <code> (HTTP <status>)`, `not run`), never the
server's messages.

`transform_execute` takes the arguments of `transform_preview` (absolute
`from_timestamp` only) plus `to`, an existing topic on the same cluster
inside `--topics`, and a required `max_records` (at most 10,000). It copies
the range through the steps with the copy pipeline of `ferrika transform
--execute`, without a consumer group, and writes at most `max_records`
records; they count against `--max-produce-records` (charged at execute,
the unwritten part given back). It is checked as a `produce` on the
destination and, like the CLI, refused under enforced PII masking unless the
first step is `mask`. Copying to another cluster is not offered over MCP
(`cross_cluster_unsupported`): use `ferrika transform --dst-profile` from
the command line, where the export policy applies. The plan shows the steps
and the range; the audit result records the counts and the steps' SHA-256.

```bash
claude mcp add ferrika-dev -- ferrika -p dev mcp --allow-write --topics "test-*"
# RabbitMQ writes limited to test queues and one exchange
claude mcp add ferrika-rabbit-dev -- ferrika mcp --allow-write \
  --allow-tools rabbit_peek,rabbit_dlq_inspect,rabbit_dlq_redrive \
  --queues "test-*" --exchanges "test.events"
```

Every write takes two calls. `mode: "plan"` checks the request (the broker
validates topic creation and config changes without applying them) and
returns what would change: per-key current and new values, per-partition
offsets and the records re-read or skipped, per-record partition and size
(never the values). `mode: "execute"` plans again and refuses
(`state_changed`) when the cluster no longer matches the confirmed plan.

How an execute is confirmed (`--confirm`, default `auto`):

| Mode | Confirmation |
|---|---|
| `elicit` | Ferrika asks the user through the client (MCP elicitation): "Run it?", and for a change that deletes data (lowering `retention.ms`/`retention.bytes`) the topic name typed back. Clients without elicitation get no write tools. |
| `token` | The plan returns a one-time token (120 s, bound to the tool and the exact arguments); the execute call must carry it. |
| `auto` | `elicit` when the client supports elicitation, `token` otherwise. |

The token only makes sure a plan was made and nothing changed since; **the
model can pass it on its own, so it is not a person's approval.** For that
rely on elicitation or on the client's own tool-approval prompt (the tools
carry `readOnlyHint: false` and `destructiveHint` annotations). There is no
mode without confirmation. An offset reset that moves more than
`--max-offset-delta` records can only be confirmed by a person.

Each write call passes the same gate as the CLI commands: the company
policy (`forbid`, `read_only`, `read_only_brokers`, `audit: required`,
strictest mode) and a read-only profile refuse it, and when they refuse a
tool outright it is left out of `tools/list` (with one stderr line at
start). The policy rule `mcp_write` applies to assistants only:
`forbidden` removes the write tools, `confirm_human` makes every write wait
for a person's confirmation in the client whatever `--confirm` says (see
docs/POLICY.md). Internal topics (names starting with `_`) are never written; `--topics <glob>`
(repeatable) narrows the writable topics further. Limits per session:
`--max-writes-per-minute` (10), `--max-produce-records` (1,000, for
`produce_messages`, `transform_execute`, `ksql_exec` inserts, `rabbit_publish`
and `rabbit_dlq_redrive` together), plans at 60
per minute, and the same refusal 5 times in a row pauses writes for 30 s.
`--allow-tools create_topic,produce_messages` offers only some tools.

Executed writes are audited as `mcp <tool>` with source `mcp` and an
`actor` such as `mcp:claude-code/2.1.4#a1b2c3d4` (client name and version as
the client reports them, plus a session id; the identity is still the OS
user), along with `mcp.session_start`, `mcp.session_end` and `mcp.declined`
for confirmations the user refused. Plans are not audited, and record
values and secret config values never are. `ferrika audit` shows an ACTOR
column.

Executed `create_topic`, `alter_topic_config` and
`reset_consumer_group_offsets` are also recorded in the operation history
with the state before them, like the same changes made in the CLI or the
desktop app: `ferrika history` lists them (FROM `mcp`) and `ferrika undo
<id>` reverts one after checking nothing changed since. They run as your OS
user, so a bare `ferrika undo` (your latest change) may pick an assistant's
change; it shows what it will revert and asks first. Produced records are
not recorded (they cannot be taken back), and there is no undo tool: a
person reverts a change. When the topic's config cannot be read just before
a config change, the change still runs but cannot be undone; the result says
so (`history_warning`).

Deleting or purging topics, ACLs, SCRAM users and quotas are not, and will
not be, MCP tools: do those in the CLI. Keep in mind that an
assistant that reads records and configs may be steered by text inside them
(prompt injection); keep `--allow-write` to development profiles or narrow
it with `--topics`, and prefer `--confirm elicit`.

### Kafka Connect (`ferrika connect`)

```bash
ferrika connect list --url http://connect:8083   # or set it once: profile add ... --connect URL
ferrika connect status orders-jdbc-sink          # config, tasks, failure traces
ferrika connect restart orders-jdbc-sink         # also pause / resume
ferrika connect apply -f s3-sink.json            # create, or replace a connector's config
ferrika connect delete s3-sink
ferrika connect stop orders-jdbc-sink            # Connect 3.5+; `connect resume` starts it again
ferrika connect offsets orders-jdbc-sink         # Connect 3.5+; -f json for the REST API's shape
ferrika connect offsets orders-jdbc-sink --reset            # preview: current and new offsets
ferrika connect offsets orders-jdbc-sink --reset --execute  # Connect 3.6+, connector stopped
ferrika connect offsets orders-jdbc-sink --set offsets.json --execute
ferrika connect topics orders-jdbc-sink          # topics it has used (KIP-558)
ferrika connect topics orders-jdbc-sink --reset --execute
```

`connect status` shows the config (secret values masked), the tasks and the
first lines of the stack trace of a failed connector or task (`-f json` has
them whole).

A stopped connector (KIP-875) runs no tasks but keeps its config; unlike a
paused one it releases its resources. Its offsets can then be reset
(`--reset`: every offset deleted, the connector starts over as if new) or
set (`--set`: the partitions given, as a JSON file or inline JSON in the
shape `connect offsets -f json` prints). A sink connector's offsets are its
consumer group's:

```json
{"offsets": [
  {"partition": {"kafka_topic": "orders", "kafka_partition": 0},
   "offset": {"kafka_offset": 1000}},
  {"partition": {"kafka_topic": "orders", "kafka_partition": 1},
   "offset": null}
]}
```

A source connector's partition and offset are the maps it stores (for the
file source, `{"filename": ...}` and `{"position": ...}`). An offset of
`null` resets that partition. Without `--execute` the command only shows the
plan; with it, it is refused unless the connector is STOPPED (run `connect
stop` first). Stopping and changing offsets are `connect.change` for the
company policy and are recorded in the history: `ferrika undo` resumes a
stopped connector and sets changed offsets back (the connector must still be
stopped). Workers before 3.5 (stop, reading offsets) or 3.6 (reset, set)
answer with an error naming the version needed.

`connect topics` lists the topics a connector has used since it was
created or its list was last reset (KIP-558, Connect 2.5+;
`topic.tracking.enable`, on by default). `--reset` previews clearing the
list and `--reset --execute` clears it (refused unless the worker sets
`topic.tracking.allow.reset`, on by default). Resetting is `connect.change`
for the company policy and is recorded in the history; it cannot be undone.
The MCP read tool `connect_topics` returns the same list.

### RabbitMQ (`ferrika rabbit`, preview)

Through the RabbitMQ management HTTP API (plugin `rabbitmq_management`);
`dlq redrive --execute` moves messages over AMQP 0-9-1.

Connections are RabbitMQ profiles in `rabbit-profiles.json` next to
`profiles.json` (separate from the Kafka profiles), passwords in the OS
credential store. A command uses `--rabbit-profile NAME`, else the active
RabbitMQ profile; `--rabbit-url`, `--vhost`, `--rabbit-user`, the password
options, `--amqp-url` and the TLS options override the profile's values.
`--rabbit-url` without `--rabbit-profile` uses no profile (a profile's
password is never sent to a URL typed by hand).

TLS: `https://` management URLs and `amqps://` are verified against the OS
trust store. For a broker certificate signed by a private CA, give the CA
file (PEM) with `--rabbit-ca-cert FILE` (`FERRIKA_RABBIT_CA_CERT`, or the
profile's `ca_cert`): the management API then trusts only that CA, AMQP
trusts it in addition to the OS store. Mutual TLS takes
`--rabbit-client-cert FILE --rabbit-client-key FILE` (PEM, unencrypted
key; `FERRIKA_RABBIT_CLIENT_CERT` / `FERRIKA_RABBIT_CLIENT_KEY`, or the
profile's `client_cert` / `client_key`); giving either replaces both of the
profile's. `rabbit profile add` stores these as absolute paths and checks
that the files exist. There is no option to skip certificate verification:
an untrusted certificate fails with `invalid peer certificate:
UnknownIssuer` and a hint to give the CA file.

Listing: `queues`, `exchanges` and `bindings` return at most `--limit`
entries (default 1000; `--limit 0` for all). Queues and exchanges are
fetched from the management API in pages of up to 500 with only the
columns shown, so a vhost with thousands of queues never comes back as one
huge response; `--name TEXT` keeps names containing `TEXT`
(case-insensitive, filtered by the broker), `--name PATTERN --regex` a
case-insensitive regular expression. The API does not page bindings: they
are fetched whole and filtered (`--name` matches the source or the
destination) and cut locally. When more entries match than are shown, stderr
says so (`Showing 1000 of 1203 matching queue(s) ...`); stdout holds only the
entries, also with `-f json`.

Under the company policy: `publish` is the category `produce`, like Kafka's
`produce`. The management API has no browse, so `peek` and `dlq inspect`
take the messages and requeue them (they are marked redelivered): they are writes in
the category `messages.peek` (refused on read-only profiles and brokers,
audited), and their output is a record export like `consume`, masked when
the policy enforces masking. The `dlq redrive` preview reads the same way
(`messages.peek`); `dlq redrive --execute` is `messages.move` and also
needs `produce` allowed, since it republishes. The policy's broker-address
rules match both the management `host:port` and the AMQP listener's.
Credentials in `--rabbit-url` (`http://user:pass@host`) also log in over
AMQP, but every command then warns that they can end up in shell history;
a profile with `--rabbit-password-stdin` avoids that.

```bash
ferrika rabbit profile add prod --rabbit-url https://rabbit.prod:15671 \
  --vhost shop --rabbit-user ops --rabbit-password-stdin --use
ferrika rabbit profile add dev --rabbit-url http://localhost:15672 --read-only
ferrika rabbit profile list                      # also: use, show, remove
ferrika rabbit queues                            # the active profile
ferrika rabbit --rabbit-profile dev exchanges --vhost other
ferrika rabbit queues --name orders --limit 50    # broker-side filter, paged
ferrika rabbit queues --name '^orders\.(eu|us)$' --regex
ferrika -f json rabbit queues --limit 0           # every queue, 500 per request
ferrika -f json rabbit bindings --name orders.dlq
ferrika rabbit peek orders.dlq -n 5              # requeues: messages get "redelivered"
ferrika rabbit publish orders -k order.created -m '{"id":1}' --content-type application/json
ferrika rabbit publish amq.default -k my-queue -m hello   # the default exchange

# A broker with a private CA, and mutual TLS:
ferrika rabbit profile add prod --rabbit-url https://rabbit.prod:15671 \
  --amqp-url amqps://rabbit.prod:5671 --rabbit-ca-cert /etc/ferrika/rabbit-ca.pem \
  --rabbit-client-cert /etc/ferrika/ops.pem --rabbit-client-key /etc/ferrika/ops.key \
  --rabbit-user ops --rabbit-password-stdin --use

# Without a profile:
export FERRIKA_RABBIT_URL=http://rabbit:15672 FERRIKA_RABBIT_USER=ops
export FERRIKA_RABBIT_PASSWORD=...               # or --rabbit-password-stdin
ferrika rabbit queues
```

Quorum queues and the delivery limit: on RabbitMQ before 4.0 a quorum
queue counts every requeue as a delivery attempt, so each peek raises a
message's `x-delivery-count`; past the queue's delivery limit
(`x-delivery-limit` or a policy's `delivery-limit`) the broker dead-letters
the message, or drops it without a dead-letter exchange (seen on 3.13.7:
with a limit of 3 the fourth peek dead-lettered the message). RabbitMQ 4.0
and later count only failed deliveries, and a peek is none (seen on 4.4.1:
28 peeks with a limit of 2 kept the message). Before `peek`, `dlq inspect`
and the `dlq redrive` preview read a quorum queue that has a limit, Ferrika
asks the broker for its version; on 3.x (or when the version cannot be
read) the read is refused unless `--allow-delivery-count` is given, which
warns and then says per message how many more peeks leave it in the queue,
or that this peek took it over the limit. The MCP `rabbit_peek` and
`rabbit_dlq_inspect` tools refuse such queues without an opt-in.

Dead-lettered messages:

```bash
ferrika rabbit dlq inspect orders.dlq -n 100     # by original queue, reason, exchange, routing key (x-death)
ferrika rabbit dlq redrive orders.dlq            # preview: where each message would go
ferrika rabbit dlq redrive orders.dlq -n 500 --execute          # asks first; --yes to skip
ferrika rabbit dlq redrive orders.dlq --to-exchange retry -k order.retry --execute
```

`--execute` connects over AMQP (`--amqp-url`, the profile's AMQP URL, or the
management host on 5672, or `amqps` on 5671 when the management URL is
https) and moves one message at a time: get without auto-ack, publish to
the original exchange and routing key of the newest `x-death` entry (or the
overrides) with `mandatory` and publisher confirms, and ack only after the
confirm. It stops at the first failure and returns that message to the
queue. Redriven messages keep their headers, `x-death` included, and
get `x-ferrika-redriven-from: <queue>`. The audit log records the counts, the
source queue and the destinations, never message bodies.

Queues, exchanges and bindings (recorded in the operation history, so
`rabbit undo` can reverse them):

```bash
ferrika rabbit queue declare orders --type quorum --arg x-delivery-limit=5
ferrika rabbit exchange declare shop --type topic
ferrika rabbit bind shop orders -k 'order.*'          # exchange -> queue
ferrika rabbit bind shop audit --destination-type exchange
ferrika rabbit unbind shop orders -k 'order.*'
ferrika rabbit queue purge orders                    # asks first; cannot be undone
ferrika rabbit queue delete orders                   # asks first; --if-empty, --if-unused, -y
ferrika rabbit exchange delete shop -y               # removes its bindings too
ferrika rabbit history                               # this broker's changes, newest first
ferrika rabbit history show 01K9ABCDEF12
ferrika rabbit undo --dry-run                        # your latest undoable change here
ferrika rabbit undo 01K9AB                           # asks first; -y to skip
```

Policy categories: `queues.create`, `queues.delete`, `queues.purge`,
`exchanges.create`, `exchanges.delete` and `bindings.change`; a read-only
RabbitMQ profile or broker refuses them all. Declaring a queue or exchange
that exists already is refused, so undoing a declaration never deletes
something the command did not make. `--arg KEY=VALUE` sends whole numbers
and `true`/`false` as numbers and booleans, JSON in quotes as JSON.

What undo does:

- a declared queue is deleted again, only while it holds no messages and
  has no consumers or bindings added since (`--force` does not override
  this; purge it first if the messages are not needed). Classic queues are
  deleted with the broker's `if-empty` and `if-unused` checks; quorum and
  stream queues support neither, so for them the check relies on the
  broker's statistics, which lag a few seconds;
- a deleted queue is declared again with its type, arguments and bindings,
  empty: its messages are lost (the history marks it `partial`);
- a declared exchange is deleted again while it has no bindings added
  since; a deleted exchange is declared again with every binding from and
  to it (where the other end still exists);
- a binding is added back or removed;
- a purge cannot be undone; it is recorded with the message count the
  broker's statistics reported.

`ferrika history --all` lists these operations too; `ferrika undo` points a
RabbitMQ operation to `ferrika rabbit undo`, which needs that broker's
connection (`--rabbit-profile` or `--rabbit-url`): it refuses another
broker than the one recorded.

### MQTT (`ferrika mqtt`, preview)

For MQTT 3.1.1 and 5 brokers (Mosquitto, EMQX, HiveMQ, MQTT-to-Kafka
bridges). Built in with the `ferrika-cli` cargo feature `mqtt` (on by
default).

Connections are MQTT profiles in `mqtt-profiles.json` next to
`profiles.json` (separate from the Kafka and RabbitMQ profiles), passwords
in the OS credential store. A command uses `--mqtt-profile NAME`, else the
active MQTT profile; `--mqtt-url`, `--mqtt-user`, the password
(`FERRIKA_MQTT_PASSWORD` or `--mqtt-password-stdin`), `--mqtt-version`
(`3.1.1`, the default, or `5`) and `--mqtt-ca-file` override the profile's
values. `--mqtt-url` without `--mqtt-profile` uses no profile. URLs are
`mqtt://host[:1883]` or `mqtts://host[:8883]` and never carry a user or
password.

```bash
ferrika mqtt profile add plant-a --mqtt-url mqtts://broker.plant-a:8883   --mqtt-ca-file ./plant-a-ca.pem --mqtt-user ops --mqtt-password-stdin --use
ferrika mqtt profile add lab --mqtt-url mqtt://localhost --mqtt-version 5 --read-only
ferrika mqtt profile list                        # also: use, show, remove

ferrika mqtt sub 'sensors/+/temperature'         # 10 messages or 30 s, whichever first
ferrika mqtt sub 'devices/#' -n 100 --duration 300 --qos 1
ferrika -f json mqtt sub 'devices/#' > out.jsonl # JSON Lines, an export under the policy
ferrika mqtt pub devices/42/cmd -m '{"reboot":true}'               # QoS 1, not retained
ferrika mqtt pub devices/42/config -m '{"interval":60}' --retain --qos 2
ferrika mqtt --mqtt-version 5 pub orders/new -m '{}' --content-type application/json -H trace:abc

ferrika mqtt retained 'devices/+/config'         # list retained messages (table or -f json)
ferrika mqtt retained clear devices/42/config    # asks first; --yes to skip
```

Every session is clean, with a fresh client id (`ferrika` and 12 random hex
digits), and sets no last will: it never takes over another client's
session and leaves nothing on the broker. Shared subscriptions
(`$share/GROUP/...`, `$queue/...`) are refused, since they would take
messages from the group's consumers. `sub` stops at `--count` (default 10)
or `--duration` seconds (default 30); `retained` stops once retained
messages stop coming for a second, after `--wait` seconds (default 5) or at
`--count` (default 500), and says when there may be more. `--timeout`
limits each step (connect, acknowledgement; default 10 s).

Under the company policy: `pub` is the category `produce` (like Kafka's
`produce` and `rabbit publish`). `retained clear` publishes an empty
retained message, which deletes the topic's retained message: category
`messages.delete`, which also needs `produce` allowed. It first looks for
the retained message; without one it changes nothing. `pub --retain` with an
empty message is refused (use `retained clear`). `sub` and `retained` are
reads, but they show message data: their output is a record export like
`consume`, masked when the policy enforces masking (or with `--mask-pii`:
payloads, topics and MQTT 5 user properties). Read-only MQTT profiles and
the policy's broker-address rules (matched on the broker's `host:port`)
refuse `pub` and `retained clear`. The audit log records topics, QoS, the
retain flag and cleared sizes, never payloads. On MQTT 3.1.1 a broker that
drops a message its ACL forbids still acknowledges it; with
`--mqtt-version 5` the broker's refusal is reported as an error.

### ksqlDB (`ferrika ksql`, preview)

A client for an existing ksqlDB server, through its REST API (Ferrika does
not run or ship ksqlDB). Tested with ksqlDB 0.29 (Confluent Platform 7.x
line). The server belongs to a Kafka profile, like the Schema Registry:

```bash
ferrika profile add prod -b kafka.prod:9092 --ksql-url https://ksql.prod:8088   --ksql-user ops --ksql-password-stdin            # password to the OS credential store
# Private CA, client certificate (PEM):
ferrika profile add prod -b kafka.prod:9092 --ksql-url https://ksql.prod:8088   --ksql-ca-location ca.pem --ksql-certificate-location client.pem --ksql-key-location client.key

ferrika ksql info                                  # version, Kafka cluster id, status
ferrika ksql streams                               # also: tables, queries, topics
ferrika ksql queries                               # with their sources, sinks and Kafka topics
ferrika ksql describe orders --extended
ferrika ksql query "SELECT * FROM order_totals WHERE id = 42;"            # pull query
ferrika ksql query "SELECT * FROM orders EMIT CHANGES;" -n 20 --timeout 30 # push query
ferrika ksql query "SELECT * FROM orders EMIT CHANGES;" --from-beginning --mask-pii
ferrika -f json ksql query "SELECT * FROM orders EMIT CHANGES;" -n 5
ferrika ksql exec "CREATE STREAM big_orders AS SELECT * FROM orders WHERE amount > 100;"
ferrika ksql exec -f migration.sql --dry-run       # categories and the policy's verdict
ferrika ksql exec -f migration.sql --yes           # - reads the statements from stdin

# A server by hand (no profile: none of its login, TLS files or read-only mark):
FERRIKA_KSQL_PASSWORD=... ferrika ksql --ksql-url http://ksql:8088 --ksql-user ops streams
```

`query` runs one `SELECT`. A push query (`EMIT CHANGES`) prints rows as
they arrive and stops after `-n/--limit` rows (default 100, at most
100,000), after `--timeout` seconds, or on Ctrl+C; the query is then closed
on the server. `-P key=value` sets query properties. `PRINT` is not
supported: read topics with `ferrika consume`, which decodes and masks
records. `exec` runs statements separated by `;` (comments and `;` inside
strings and quoted names are handled); it does not run queries. It stops at
the first failing statement; the ones after it are not run. `SET`, `UNSET`,
`DEFINE` and `UNDEFINE` apply to the statements after them in the same
`exec`.

Under the company policy each write statement is checked for its
categories before anything is sent, and one refusal refuses the whole
script:

| Statement | Categories |
| --- | --- |
| `CREATE STREAM/TABLE/TYPE` | `ksql.create`; with `AS SELECT` or a `PARTITIONS` property also `topics.create` |
| `CREATE SOURCE/SINK CONNECTOR`, `DROP CONNECTOR` | `connect.change` |
| `DROP STREAM/TABLE/TYPE` | `ksql.drop`; with `DELETE TOPIC` also `topics.delete` |
| `INSERT INTO ... VALUES/SELECT` | `ksql.insert` and `produce` |
| `TERMINATE`, `PAUSE`, `RESUME` | `ksql.terminate` |
| `ALTER STREAM/TABLE` | `ksql.alter` |
| anything else (or using `${variables}`) | every category above and `config.change` |
| `SELECT`, `SHOW`/`LIST`, `DESCRIBE`, `EXPLAIN`, `ASSERT`, `SET`/`DEFINE` | none |

A read-only profile refuses writes. The policy's profile and broker rules
match the profile's name, its brokers and the ksqlDB server's `host:port`
(with `--ksql-url` only the server's). Each write is recorded in the audit
log before it is sent (`ksql exec`, target such as `INSERT INTO ORDERS
VALUES`: keywords and names, never literals) and again with its result.
`query` rows are record data: on a terminal they are viewed, redirected or
piped they are an export like `consume` (refused under `export: forbidden`,
recorded under `export: audited`), masked with `--mask-pii` or when the
policy enforces masking.

### Client quotas (`ferrika quota`)

```bash
ferrika quota list
ferrika quota set --user billing-svc --key producer_byte_rate --value 1048576
ferrika quota set --client-id-default --key consumer_byte_rate --value 5242880
ferrika quota set --user-default --key producer_byte_rate --value 2097152
ferrika quota remove --user billing-svc --key producer_byte_rate
```

`--user-default`, `--client-id-default` and `--ip-default` name the default
quota of that kind (it applies to every user, client id or IP without its
own); listings show it as `<default>`, e.g. `user=<default>`. `--user default`
and `--client-id default` name a user or client id that is really called
`default` (earlier releases took them as the default entity; the command
prints a note when you pass them). `--ip default` still means the default IP
quota, since `default` is no IP address.

### SCRAM users (`ferrika user`)

```bash
ferrika user list
FERRIKA_SCRAM_PASSWORD=... ferrika user create billing-svc --mechanism SCRAM-SHA-512
ferrika user delete billing-svc --mechanism SCRAM-SHA-512
```

The password is salted locally (PBKDF2); only the salted form reaches the cluster.

### Audit log (`ferrika audit`)

Every operation that changes a cluster — commands as requested — is appended to `~/.ferrika/audit.log` (JSON Lines,
next to `profiles.json`). Targets are recorded, never payloads or config values.
A second line records the result: the outcome of changes `ferrika undo` can
revert, and `finished without error` or `failed` for commands that write records
(`produce`, `generate`, `restore`, ...; the error itself is not logged, as it
can quote a record).

```bash
ferrika audit            # last 30 entries
ferrika -f json audit -n 100
ferrika audit --source mcp            # what AI assistants did (also gui, cli)
ferrika audit --actor claude-code -n 100
ferrika audit --failed                # failed and refused operations only
ferrika audit verify     # check the hash chain; names the first edited line
```

Each line carries the OS user and a SHA-256 hash chained to the line before.
A signed company policy can make read-only targets, forbidden actions and PII
masking mandatory, and forbid or audit record export:
`ferrika policy keygen | sign | verify | show`, see
[docs/POLICY.md](POLICY.md).

### History and undo (`ferrika history`, `ferrika undo`)

Changes made from the CLI are also recorded with the state they
replaced, in `~/.ferrika/history.jsonl` (next to the audit log; config
values live here, never in the audit log). Undo puts that state back:
topic and broker configs, replication, offset resets and deletions,
deleted groups (their offsets), ACLs, quotas, new SCRAM users, schema
compatibility, versions and deleted subjects, connector configs,
pause/resume/stop and connector offsets, and new topics while they are
still empty. Deleting or
purging topics, adding partitions, replacing or deleting passwords and
producing cannot be undone (prompts say so).

```bash
ferrika history                    # this cluster's changes, newest first
ferrika history --all --undoable   # every cluster, only what can be undone
ferrika history show 01K9ABCDEF12  # before/after values, limits
ferrika undo --dry-run             # what undoing your latest change would do
ferrika undo 01K9AB                # id prefix (6+ characters); asks first
ferrika undo 01K9AB --force        # even though the state changed since
ferrika undo 01K9AB -y --accept-legacy   # an entry recorded by 0.1, without the second prompt
```

Undo reads the current state first: if someone changed it since, it shows
before / recorded / current and stops unless `--force`. It is a change like
any other (company policy, read-only profiles, audit), checked under the
category of what it does (undoing a topic creation is a topic deletion), and
it is recorded too, so undoing an undo applies the change again.

Each entry is tied to the audit log by its `op_digest`; the AUDIT column
of `ferrika history` says whether it matches (`verified`), was recorded by
0.1 (`legacy digest (scope not covered)`: undo shows the cluster and asks
again), has no audit entry, or was edited (undo refuses it). Undo also
refuses to run on another cluster than the recorded one (the same cluster
id when one was recorded). A failed undo of several steps is not rolled
back; its message lists the steps it applied and the ones it did not run.
The journal is rotated to `history.jsonl.1` once it grows past 1 MiB of
recent operations; both files are read. Trimming copies the lines it keeps
byte for byte, so a journal shared with a newer Ferrika keeps the event
kinds and fields this version does not know. Details:
[POLICY.md](POLICY.md#history-digests).

### 2. Topic Management (`ferrika topics`)
```bash
# List topics
ferrika topics list

# Include internal system topics
ferrika topics list -a

# Describe topic partitions and replicas
ferrika topics describe orders-v1

# Create a new topic
ferrika topics create user-events --partitions 6 --replication 1 -c retention.ms=604800000

# Without -p/-r the broker's num.partitions and default.replication.factor
# apply (as with kafka-topics.sh; Kafka 2.4+, older brokers get 1); the
# resulting counts are printed
ferrika topics create user-events

# Show a topic's config overrides, then change only the listed keys
# (other overrides are kept; uses IncrementalAlterConfigs, PLAINTEXT/SASL_PLAIN)
ferrika topics config user-events
ferrika topics config user-events --set retention.ms=86400000 --delete max.message.bytes
ferrika topics config user-events --set retention.ms=abc --dry-run   # broker validates only

# New topic with the partitions, replication factor and config overrides of another
ferrika topics clone user-events user-events-v2

# Change the replication factor, moving as little data as possible
ferrika topics set-replication user-events 3

# Move partition leadership back to the preferred replicas (all topics, or the named ones)
ferrika topics elect-leaders
ferrika topics elect-leaders user-events

# Delete every record but keep the topic (all partitions, or -p N for one)
ferrika topics purge user-events --yes
ferrika topics purge user-events -p 2 --yes

# Delete a topic
ferrika topics delete old-topic --yes

# Messages over time (alias: timeline): records per time bucket from offset
# lookups, no record is read. Last 24 hours by default, about 48 buckets, UTC.
ferrika topics histogram orders
ferrika topics histogram orders --since 7d --bucket 1h -p 0 -p 1
ferrika topics histogram orders --from "2026-11-02 09:00" --to "2026-11-02 12:00" --by-partition
ferrika topics histogram orders --all -f json
# Count by the records' own timestamps instead (reads them; up to --limit records)
ferrika topics histogram orders --since 1h --exact
```

`topics histogram` asks the brokers, for every bucket boundary, which offset
is the first at or after that time, and counts offset differences. Partitions
with nothing in a span are not asked about it again, so quiet topics cost few
lookups. Counts are offset ranges: transaction markers, aborted records and
records removed by compaction are counted (`--exact` reads the records and
counts them by their timestamps). With CreateTime, a record produced with an
old timestamp is counted where it was written. Records "after range" are
usually future timestamps (clock skew). Buckets before the oldest retained
record are shown as deleted, not empty. The output ends with a `consume`
command that reads the busiest bucket. More than 200,000 partition lookups
need `--yes`.

Looking a topic up never creates it: `describe`, `consume`, `topics histogram`
and the other read and admin commands set `allow.auto.create.topics=false`, so
a typo fails with "unknown topic" instead of leaving an empty topic behind.
`produce` and `restore` follow the broker's `auto.create.topics.enable`, as a
Kafka producer normally does. Anyone embedding the client can override either
side with `KafkaClientConfig::with_property("allow.auto.create.topics", "true")`
(`extra_properties`); there is no CLI flag for it. Topics whose names start
with `_` (`__consumer_offsets`, `_schemas`, `_confluent-*`) count as internal
(topic lists and cluster comparisons hide them unless you pass `-a` /
`--include-internal`).

### 3. Message Producer (`ferrika produce`)
```bash
# Produce a single message with key and headers
ferrika produce orders-v1 -k "order-101" -m '{"status":"paid","amount":99.5}' -H "env:prod" -H "source:api"

# Stream messages from stdin
cat events.txt | ferrika produce raw-logs

# Stream key:value records from stdin
echo "user-42:login_success" | ferrika produce user-logins -s ":"
```

From stdin, Ctrl+C stops reading and waits for the messages already sent to
be confirmed; a second Ctrl+C (or a first one after the input ended) stops
waiting, reports how many were delivered and how many are not confirmed,
and exits with an error (audited as interrupted). Unconfirmed messages may
still reach the topic.

### 4. Message Consumer (`ferrika consume`)

Select fields or value expressions with `--columns`, optionally naming them with
`as`. For example `ferrika -f table consume orders -b -n 20 --columns
'key,$.user.id as user,$.amount' --sort-by '$.amount:desc'`. Sorting needs a
bounded `-n`; it sorts the matched records read, rather than searching the entire
topic for the largest or smallest values. With a consumer group, offsets are stored only after the whole
sorted batch reaches stdout. Use `-f csv` for
spreadsheet output or `-f json` to add a `columns` object to each JSON line.
CSV cells that begin with spreadsheet formula characters are escaped. Missing
values sort last. Columns see decoded values (with `-D`) and the same masking
as the displayed record. Multi-topic tables include a topic column.

```bash
# Read several topics, or select topics once by regex or consumer group
ferrika consume orders-eu orders-us -b -n 10
ferrika consume --topics-regex '^orders-' -b -n 10
ferrika consume --topics-of-group billing -b -n 10

# Consume from latest offsets
ferrika consume orders-v1

# Consume from the beginning with formatted JSON
ferrika consume orders-v1 -b --pretty-json

# Consume specific partition and seek offset
ferrika consume orders-v1 -p 0 --offset 12000

# Filter messages in real-time by payload content
ferrika consume orders-v1 -b -G "ERROR"

# Filter by key and export matched records to JSONL file
ferrika consume orders-v1 -k "user-" -s matched_users.jsonl

# Filter by fields of JSON records (Avro/Protobuf too, with -D)
ferrika consume orders-v1 -b -W '$.amount > 100 && $.status == "PAID"'
ferrika consume orders-v1 -b -W 'key =~ "^eu-" && headers.source exists'

# Filter by headers: KEY:VALUE = value contains (case-insensitive unless
# --case-sensitive), KEY=VALUE = exact value; repeat it and every one must match
ferrika consume orders-v1 -b --header-filter env=prod --header-filter trace_id:abc

# Limit message count or idle timeout
ferrika consume orders-v1 -n 100 -t 5000

# Apicurio Registry: use /apis/ccompat/v7 for 3.x, /apis/ccompat/v6 for 2.x
ferrika profile add apicurio -b localhost:9092 --schema-registry http://localhost:8080/apis/ccompat/v7 --schema-registry-flavor apicurio
ferrika -p apicurio consume orders -D

# Decode Confluent Schema Registry wire-format headers (0x00 + 4-byte Schema ID)
ferrika consume orders-v1 -b -D

# Decode Protobuf without a Schema Registry, from .proto files (imports are
# looked up in --proto-include) or a descriptor set (protoc --include_imports
# --descriptor_set_out=orders.pb)
ferrika consume orders-v1 -b --proto-file protos/shop/v1/order.proto \
  --proto-include protos --value-proto-type shop.v1.Order --key-proto-type shop.v1.OrderKey
ferrika consume orders-v1 -b --proto-descriptor orders.pb --value-proto-type shop.v1.Order
# A fixed 4-byte envelope before each message; a Confluent header is stripped
# when present unless --proto-wire-header none
ferrika consume telemetry-v1 -b --proto-file telemetry.proto --value-proto-type Reading \
  --proto-skip-bytes 4

# Inspect raw binary payloads with canonical 16-byte hexdump
ferrika consume telemetry-v1 -b --hex
```

  A selector is resolved once at the start and may select up to 50 topics.
  Regex and group selectors omit internal topics; name one explicitly to read
  it. The group selector includes committed offsets and active assignments.
  `--partition` and `--offset` require a single selected topic. Multi-topic
  text output identifies each record's topic; JSON records include it too.
  MCP `peek_messages` accepts `topics`, `topics_regex`, or `topics_of_group`
  in place of `topic`, with the same limit and selection rules.

`consume --value-format auto` and `--key-format auto` opt in to format detection. With a configured registry, its Confluent or configured Apicurio wire format is tried first, followed by JSON, a complete MessagePack map or array (not plain text), well-formed XML, plain UTF-8 text and hex (bytes that are not valid UTF-8 or hold control characters). Without a format option nothing changes. The same options accept `json`, `msgpack`, `xml`, `text` and `hex` to select a format explicitly. MCP `peek_messages` accepts `value_format` and `key_format` with the same values. JSON output includes `detected_format` and `detected_key_format` (and `decode_error` / `key_decode_error` on failure) when a format option is set; expressions can read it as `detected_format`. MessagePack converts to JSON: binary and extension data use base64, extension values have `type` and `data`, and non-string map keys become strings. XML is text: `$` sees the document string and XML paths are not available in `--where`. An explicit format that does not fit shows a bounded hex preview (128 bytes) and the reason in text, JSON and MCP output, and counts as a poison record (`decode_error`); transient registry lookup failures are not poison records.

Filter expressions (`-W`/`--where`, expressions that start with
`$` or `?`, with a record field followed by an operator, such as
`key =~ "^eu-"`, or with a function call such as `lower(key) == "eu-1"`, and
MCP `peek_messages`):

| Part | Meaning |
|---|---|
| `$.a.b`, `$.items[0]`, `$["odd key"]`, `$` | A field of the JSON value; `$` alone is the whole value |
| `key`, `partition`, `offset`, `timestamp`, `headers.<name>` | Record fields (timestamp in epoch ms) |
| `decode_error`, `decode_error_message` | `decode_error` is `true` for a poison record: its value carries a Schema Registry schema id and its bytes do not decode with that schema, the schema cannot be used, or the registry answered that it has no schema with that id (HTTP 404, error code 40403). A key that did not decode and a lookup that may pass later (timeout, unreachable registry, server error) do not set it, nor do records read without a Schema Registry. `decode_error_message` names every failure of the value and the key, transient ones included (`value: decode failed: …`, `key: lookup failed: …`), and is missing when nothing failed. `consume -D` and MCP `peek_messages` decode; elsewhere (`transform` included) `decode_error` is `false` |
| `== != > >= < <=` | Compare; a number and a numeric string compare as numbers |
| `=~ "regex"`, `contains "text"` | Case-insensitive match (`=~` too: `key =~ "^EU-"` matches `eu-1`); `contains` also checks array elements. Start a `=~` pattern with `(?-i)` for a case-sensitive match: `$.status =~ "(?-i)ERROR"` matches `ERROR` but not `error` |
| `exists`, `&&`/`and`, `\|\|`/`or`, `!`/`not`, `( )` | Presence and logic; a bare field is true unless missing, null, false, 0 or "" |
| `+ - * / %`, `( )` | Arithmetic: `$.price * $.qty > 100`, `offset % 2 == 0`. `-` subtracts only right after an operand, so `$.a-b` is the field `a-b` and `> -5` compares with minus five. Integers stay exact; `/` always gives a decimal number. An overflow, a division by zero or an operand that is not a number (or numeric string) makes the value missing, so `>`, `<` and `==` with it are false |
| `500ms`, `30s`, `5m`, `2h`, `1d` | Durations in milliseconds (whole numbers): `timestamp > now() - 5m` |
| `lower(t)`, `upper(t)`, `trim(t)` | Text functions (numbers and booleans are read as text) |
| `len(v)` | Characters of a text, elements of an array or keys of an object |
| `starts_with(t, p)`, `ends_with(t, s)` | Prefix and suffix tests; they match case (`starts_with(lower(key), "eu")` ignores it) |
| `contains(v, part)`, `matches(t, "regex")` | The same as `v contains part` and `t =~ "regex"` (both ignore case); the pattern must be quoted and is checked when the expression is read. The `=~` and `matches()` patterns of one expression may take at most 4 MiB compiled together (a pattern such as `\w{50}` takes about 0.9 MB); a larger set is refused when the expression is read |
| `number(v)`, `int(v)`, `string(v)`, `abs(n)` | Conversions: `number("42") == 42`, `int(12.9) == 12` (drops the fraction), `string(partition) == "2"`, `abs($.delta) > 10` |
| `coalesce(a, b, …)` | The first argument that is present and not `null`: `coalesce($.user.id, $.userId) == "u1"` |
| `now()`, `ts("2024-05-01T12:00:00Z")` | Epoch ms: the current time, and an RFC 3339 time (a quoted time is checked when the expression is read; `ts($.created_at)` reads the field). A bounded read uses one `now()`, the time it started, for every record: MCP `peek_messages`, and `consume` with a `--to-timestamp` already past (each partition is read to the end it had at the start). A live `consume` reads the clock for each record, so `timestamp > now() - 5m` is a sliding window |

With `-g`, the group's offsets are committed for the records the command
handled. When the reader of stdout goes away (`ferrika consume orders-v1 -g
audit -b | head -3`), only records whose whole line reached stdout count:
their offsets are committed (per partition, the last such record + 1), the
command exits 0, and the next run with the group starts after them. Records
read but not written yet are read again by that run.

Apicurio profiles (`--schema-registry-flavor apicurio`) use the
compatibility API for the `schema` commands and four-byte record ids.
Global and content ids in Kafka key or value headers (`apicurio.value.globalId`,
`apicurio.key.contentId`, eight-byte big-endian) and eight-byte global ids
after the magic byte are looked up through the native API (v3 first, v2 for
Apicurio 2.x) with the same credentials, TLS settings and timeout. Without
`--apicurio-wire-id`, an eight-byte payload id is recognised only when its
high four bytes are zero, since that cannot be a four-byte id. Payloads
from Apicurio serializers that write eight-byte ids without headers need
`--apicurio-wire-id global` or `--apicurio-wire-id content` on
`profile add`; the profile then reads every payload id as eight bytes. When
the id response does not name the artifact type, the type is read with an
artifact search, so the registry user needs read access to it. Native schema
references and Apicurio's own Protobuf framing are not resolved.

Protobuf types without a Schema Registry can be kept in the profile, with
rules that map topics (a name, a glob such as `orders.*` or a `/regex/`
that matches the whole name) to the key and value types. `consume -D` and
MCP `peek_messages` then decode those topics; the first rule that matches a
topic and names a type for the key (or value) is used, and a rule wins over
the Schema Registry. Command-line `--proto-*` options add files to the
profile's, and `--value-proto-type`/`--key-proto-type` come before its
rules.

```bash
ferrika profile protobuf prod --proto-file protos/shop/v1/order.proto --proto-include protos \
  --topic 'orders.*' --value-proto-type shop.v1.Order --key-proto-type shop.v1.OrderKey
ferrika profile protobuf prod --proto-descriptor telemetry.pb \
  --topic '/telemetry-v[0-9]+/' --value-proto-type Reading --proto-skip-bytes 4
ferrika profile protobuf prod                          # show the setting
ferrika profile protobuf prod --remove-topic 'orders.*'
ferrika profile protobuf prod --clear
ferrika -p prod consume orders.eu -b -D
```

Paths are stored as absolute paths. The files are loaded and every rule's
types looked up before the profile is saved, and again by each command, so
an edited `.proto` file is picked up without saving the profile again. When
the profile's files no longer load (moved, deleted, a broken edit),
`consume -D` prints one warning and MCP `peek_messages` adds a `note`;
topics without a rule still decode through the Schema Registry, and
records of the topics the rules map are shown undecoded with the error in
their label. Types and files given on the command line
(`--value-proto-type`, `--proto-file`, ...) must load, or the command
stops.

With a local rule, a Confluent wire-format header is only stripped: its
schema id and Protobuf message-index list are ignored, and the record is
decoded as the rule's type. Give each message type its own topic rule.

List the paths a subject's schema gives, e.g. to write `--where`: `ferrika schema fields --topic orders-v1 --plain` (or `ferrika schema fields orders-v1-value` for types, flags and enum values).

### 5. Cluster & Consumer Group Monitor (`ferrika monitor`)
```bash
# View all consumer groups
ferrika monitor lag

# View partition lag for a specific consumer group
ferrika monitor lag billing-service

# Live continuous monitor mode (refreshes every 2 seconds)
ferrika monitor lag billing-service -w -i 2

# Inspect broker health and metadata
ferrika monitor brokers
```

On Kafka 4 the group list has a TYPE column: `classic`, `consumer` (the
KIP-848 consumer group protocol, `group.protocol=consumer`), `share` (KIP-932
share groups) or `streams`. librdkafka describes groups with DescribeGroups,
which only knows classic groups, so Ferrika reads the others with
ListGroups v5, ConsumerGroupDescribe and ShareGroupDescribe (state, members,
assignments). On older brokers, or with GSSAPI (which these native requests
do not support), every group is shown as librdkafka describes it.

Consumer-protocol groups commit offsets like classic ones, so their lag is
the same. Share groups have no committed offsets: the list shows `-` for
their lag, and `monitor lag <share-group>` shows the members and, per
partition, the share-partition start offset (DescribeShareGroupOffsets) and
the end offset. The lag column is filled only where the broker reports it
(Kafka 4.2+); Kafka 4.1 stores the start offset lazily, so it can trail
records already acknowledged and is not turned into a lag.

```bash

# Start Prometheus metrics exporter & K8s healthcheck server (default port 9102)
# Binds to 127.0.0.1 by default (no auth); add --host 0.0.0.0 to expose it, e.g. in a pod
ferrika monitor export -P 9102 -i 15
# Endpoints:
#   http://127.0.0.1:9102/metrics (Prometheus exposition format)
#   http://127.0.0.1:9102/healthz (Liveness/Readiness probe)
```

### 6. Performance Benchmark (`ferrika bench`)
```bash
# Benchmark producer throughput (50,000 records of 1 KB with LZ4 compression)
ferrika bench produce perf-test -n 50000 -s 1024 -c lz4
# Codecs: none, gzip, snappy, lz4, zstd (zstd is built in from bundled sources)
ferrika bench produce perf-test -n 50000 -c zstd

# Benchmark consumer throughput
ferrika bench consume perf-test -n 50000 -t 30

# Output results in machine-readable JSON
ferrika -f json bench produce perf-test -n 10000
```

### 7. Schema Registry & Wire-Format (`ferrika schema`)
```bash
# List all registered subjects in Schema Registry
ferrika schema list -S http://localhost:8081

# Fetch schema definition by its global ID
ferrika schema get 42 -S http://localhost:8081

# Fetch latest schema for a subject
ferrika schema subject orders-value -S http://localhost:8081

# Decode hexadecimal message to inspect schema ID, headers, and payload
ferrika schema decode "00 00 00 00 2a 7b 22 69 64 22 3a 31 7d"

# Ask the registry whether a candidate schema would be accepted (the subject's own level)
ferrika schema check orders-value -f ./candidate-schema.avsc --fail-on-incompatible

# What-if under another mode, evaluated locally field by field (Avro and JSON)
ferrika schema check orders-value -f ./candidate-schema.avsc -m full_transitive

# Register a schema that uses others: --reference NAME=SUBJECT:VERSION, repeatable.
# NAME is the Avro named type, the Protobuf import path or the JSON Schema $ref;
# VERSION is a number or `latest` (resolved to the current number before sending)
ferrika schema register money-value -f ./money.avsc
ferrika schema register orders-value -f ./order.avsc \
  --reference com.acme.Money=money-value:latest
ferrika schema register orders-proto-value -t PROTOBUF -f ./order.proto \
  --reference common/money.proto=money-proto-value:1

# Check a candidate with references: the registry resolves them and decides.
# The local field-level comparison is skipped when the candidate or the latest
# version has references (it cannot follow them), and -m is refused with --reference
ferrika schema check orders-value -f ./order-v2.avsc --reference com.acme.Money=money-value:latest

# `schema get` and `schema subject` show a schema's references (table and JSON)

# Offline diff and evolutionary compatibility analysis between two local schema files
ferrika schema diff-schema ./schemas/order-v1.avsc ./schemas/order-v2.avsc -m full

# Exit 1 when a field was added, deleted or changed (0 when none, 2 on errors)
ferrika schema diff-schema ./schemas/order-v1.avsc ./schemas/order-v2.avsc --exit-code
```

#### Inferring a schema for a topic without one (`ferrika schema infer`)

`schema infer` reads a sample of a topic's JSON records (the newest 500,
spread over the partitions; `-n`, `--from-beginning`, `--from-timestamp`,
`-p PARTITION`), without a consumer group, and writes a schema for them:
JSON Schema draft 2020-12 (the default), Avro or Protobuf (proto3).

```bash
# JSON Schema on stdout; the report (fields below the required ratio,
# conflicting types, notes) goes to stderr
ferrika schema infer orders

# Avro into a file; fields present in at least 95% of the records are required
ferrika schema infer orders --format avro --required-ratio 0.95 --namespace com.acme -o orders.avsc

# Protobuf, with google.protobuf.Timestamp for RFC 3339 date-times
ferrika schema infer orders --format protobuf --logical-types

# The record keys instead of the values (plain-text keys are strings)
ferrika schema infer orders --key

# Check against the registry, then register (asks first unless --yes)
ferrika schema infer orders --format avro --register orders-value --dry-run
ferrika schema infer orders --format avro --register orders-value
```

How the schema is built:

- Types per place: `integer` (Avro `long`, Protobuf `int64`, or `uint64` past
  the int64 range), `number` when any value has a fraction (`double`),
  `string`, `boolean`, nested objects (Avro records named after the topic
  and the path, Protobuf nested messages) and arrays, with the items of every
  array merged. A place that held `null` is nullable (`["string", "null"]`;
  Avro `["null", T]` with `"default": null`; Protobuf `optional`).
- `required`: the fields present in at least `--required-ratio` of the
  objects at their place (default `1.0`, every one). In Avro and Protobuf the
  other fields are optional. Below `1.0`, a field can be required although
  some sampled records lack it: those records do not validate against the
  schema (and Avro cannot encode them).
- Values of different types at one place (a string here, a number there)
  are written as a union (Protobuf: `google.protobuf.Value`) and listed as
  conflicts; `--fail-on-conflict` makes them an error. Schema Registry
  accepts `google.protobuf.Value` and `Struct`, but Ferrika's own Protobuf
  decoder cannot read them yet; the report notes it.
- Protobuf: proto3 refuses two fields with the same JSON name (`foo_bar`
  and `fooBar`); the later one in name order gets a number (`foo_bar2`),
  with a note, and JSON with its original key does not map to it.
- Formats, only when every string at the place matches: `date-time`
  (RFC 3339), `date`, `uuid`, `email`, `uri`.
- Objects whose keys are data (ids, emails, dates, more than 200 keys, or
  many keys none of which is in half the objects) become maps
  (`additionalProperties`, Avro `map`, Protobuf `map<string, T>`); the keys
  are not written. Keys Avro or Protobuf cannot use as field names
  (`first-name`) make the object a map there too, with a note.
- `--enums` writes strings with at most `--max-enum-values` (10) distinct
  values, each seen about twice on average, as enums (JSON Schema `enum`,
  Avro `enum` when the values are Avro names; Protobuf keeps strings). Values
  under sensitive keys (passwords, tokens, accounts, names) and values the
  PII masking would change never become enum values.
- `--logical-types`: Avro `timestamp-millis` for integers that all read as
  epoch milliseconds (2000 to 2100) and `uuid` for UUID strings; Protobuf
  `google.protobuf.Timestamp` for date-times. `--no-additional-properties`
  closes JSON Schema records (`additionalProperties: false`).
- Fields are sorted by name and Protobuf fields numbered in that order, so
  the same records give the same schema. Records that are not JSON, without
  a value, or in Schema Registry wire format (the topic already has a
  schema; the ids are named) are counted and left out.

The schema names the records' fields, so `schema infer` passes the export
gate like `consume` (`-o` as a file export; stdout when redirected); under
enforced PII masking `--enums` is refused. `--register SUBJECT` is a
`schema register` for the write gate (not with `--dry-run`): when the subject
exists, the registry first checks the schema under the subject's
compatibility level (against every version, or the latest where that is not
supported) and an incompatible schema is not registered; then it is
registered through the same path as `schema register` (audit entry and
change history, so `ferrika undo` soft-deletes the version). `-f json`
prints one document with the schema text, the sample counts, the report and
the registration.

### 8. Synthetic Mock Event Generator (`ferrika generate`)
```bash
# Generate e-commerce order events at 10 events/sec (continuous)
ferrika generate orders-v1 --template ecommerce -r 10

# Generate 500 IoT telemetry messages at 50 events/sec with device key prefix
ferrika generate iot-telemetry -T iot -r 50 -n 500 -k "dev-"

# Generate web access logs with verbose real-time output
ferrika generate web-logs -T web -r 25 -v

# Generate events wrapped in Confluent Schema Registry wire-format
ferrika generate financial-tx -T financial -r 20 --schema-id 101

# Generate custom JSON events using dynamic interpolation tokens
ferrika generate custom-events --custom '{"event_id":"{{uuid}}","seq":{{index}},"status":"{{status}}"}' -r 5 -n 50
```

### 9. Topic Mirror & Cross-Cluster Replicator (`ferrika mirror`)
```bash
# Mirror messages between topics on the same cluster
ferrika mirror orders-v1 orders-v1-backup -b

# Mirror dead-letter queue (DLQ) messages with error filter
ferrika mirror orders-dlq orders-retry -b -G "RETRYABLE"

# Cross-cluster replication from production to staging with rate throttling
ferrika mirror orders-v1 orders-v1 --src-profile prod --dst-profile staging -b -r 500

# Replicate specific partition with key filtering and limit to 10,000 messages
ferrika mirror telemetry telemetry-staging -p 0 -k "sensor-temp" -n 10000

# Resumable: a later run with the same group continues where this one stopped.
# An offset is committed only after its record reached the destination, so a
# failed or interrupted run copies records again instead of skipping them.
ferrika mirror orders-v1 orders-v1 --src-profile prod --dst-profile staging -g orders-mirror -b

# Mask PII in keys, values and header values on the way (--mask=redact hides
# whole values). Needed under enforced masking or a policy's
# `copy_down: masked` into a lower environment; not combined with -G/-k/--header-filter.
ferrika mirror orders-v1 orders-v1 --src-profile prod --dst-profile dev -b --mask
```

Records are copied with their headers in order, including repeated keys and
headers with a null value (written as null, not as an empty value; `--mask`
leaves them null).

### Stream transform (`ferrika transform`)

Copies records from a topic (on the cluster the global options select) to
another topic, through steps applied in the order they are given:

| Step | Effect |
| --- | --- |
| `--filter EXPR` | Keep records the expression matches (the `consume --where` syntax: `$.user.country == "KR"`, `$.amount > 100`, `key =~ "^order-"`, `headers.source == "web"`, `&&`, `\|\|`, `!`; `=~` ignores case unless the pattern starts with `(?-i)`) |
| `--drop FIELD` | Remove a value field (`user.email`, `items.0`) |
| `--rename OLD=NEW` | Move a value field to another name or path |
| `--set FIELD=JSON` | Set a value field to a JSON value (`env='"staging"'`, `retries=0`) |
| `--rekey FIELD` | Use a value field as the record key (text as is, other JSON as JSON text, `null` as no key) |
| `--mask[=redact]` | Mask PII in the key, the value and header values (partial by default) |
| `--sample N` | Keep one record in N: those whose offset is a multiple of N |

Field steps work on values that are JSON objects. Other values (text,
binary, JSON scalars and arrays) pass through them unchanged and are counted
as "not JSON"; a `$.` filter on them is false. A value no step changed is
written byte for byte; a changed one is written as compact JSON. Source
timestamps and headers are kept; the partition follows the (new) key.
Headers with a null value are written as null in their original positions:
`--mask` leaves them null, and `--filter` reads them as missing
(`headers.trace exists` is false for a null `trace`). The dry run shows
their value as `null`.

Without `--execute` the command is a dry run: it prints up to 10 transformed
records (or `-n`) as JSON lines on stdout and writes nothing; the summary
goes to stderr. With `--execute` it writes them and prints the summary
(`-f json` for JSON). It exits non-zero when a write fails.

```bash
# Preview: Korean orders over 100, without the e-mail field
ferrika transform orders --to orders-kr -b \
  --filter '$.user.country == "KR" && $.amount > 100' --drop user.email

# Copy a masked 1% sample of what is in the topic now to staging, then stop
ferrika -p prod transform orders --to orders --dst-profile staging \
  --mask --sample 100 --from-beginning --until-end --execute

# Re-key by customer and tag the copy; resumable with a consumer group
ferrika transform orders --to orders-by-customer --rekey customer.id \
  --set 'copied_by="ferrika"' -g orders-rekey -b --execute

# Avro/Protobuf values decoded with the Schema Registry, written as JSON
ferrika transform payments --to payments-json -D --rename amt=amount \
  --from-timestamp 1767225600000 --until-end --execute

# Copy one day (2026-01-01 UTC) of orders, then stop
ferrika transform orders --to orders-20260101 \
  --from-timestamp 1767225600000 --to-timestamp 1767311999999 --execute
```

- Start: the current end (default), `-b/--from-beginning`,
  `--from-timestamp MS`, or a consumer group's committed offsets (`-g`).
- Stop: `-n/--max-records` written, `--until-end` (each partition up to the
  end it had when the run started), `--to-timestamp MS` (each partition at
  its first record after that time, which is not copied; when the time is
  already past, also at the end the partition had when the run started),
  or Ctrl-C. With `-g`, records after `--to-timestamp` are not committed.
- `-g/--group` (with `--execute`): an offset is committed only after the
  destination acknowledged the record, so a failed or interrupted run copies
  records again rather than skipping them (at least once). A dry run ignores
  it.
- `-D` decodes the value only; keys are not decoded.
- Policy: `--execute` passes the same checks as `mirror` (the destination's
  write gate, and the export gate when the destination is another cluster).
  Under enforced PII masking a run, dry or not, is refused unless `--mask` is
  the first step, so no other step sees raw values. The audit log records
  the counts and a SHA-256 of the steps, never the steps themselves or
  record data.

### 10. Consumer Group Offset Reset & Replay (`ferrika offset reset`)
```bash
# Dry-run simulation: Preview resetting consumer group to the beginning (earliest)
ferrika offset reset billing-service -t orders-v1 --to-earliest

# Execute reset to high watermark (skip all accumulated consumer group lag)
ferrika offset reset billing-service -t orders-v1 --to-latest --execute

# Rewind consumer group by 1,000 messages (replay historical events)
ferrika offset reset billing-service -t orders-v1 --shift-by -1000 --execute

# Reset specific partition to explicit offset
ferrika offset reset billing-service -t orders-v1 -p 0 --to-offset 150000 --execute

# Delete idle consumer groups and their committed offsets (groups with members are refused)
ferrika offset delete-group old-billing-service stale-etl-group --yes
```

An offset reset needs the group to be empty; this holds for classic and
consumer-protocol (KIP-848) groups alike. A share group (KIP-932) is refused,
also in a dry run: it has no committed offsets, and its start offsets are
moved with `kafka-share-groups.sh --reset-offsets`.

### 11. Topic Backup & Restore (`ferrika dump` & `ferrika restore`)
```bash
# Export topic data to JSON Lines file with metadata and Base64 payloads
ferrika dump orders-v1 -o ./orders_backup.jsonl -b

# Dump specific partition with message count limit
ferrika dump iot-telemetry -o ./telemetry_p0.jsonl -p 0 -n 10000

# Restore events from backup file to existing or new topic
ferrika restore orders-v1 -i ./orders_backup.jsonl

# Restore events strictly preserving their original source partition IDs
ferrika restore orders-v1 -i ./orders_backup.jsonl --preserve-partitions
```

A dump line has `headers` (text) and `headers_base64` objects. Only a record
that those objects cannot hold exactly (a repeated header key, a binary
header before a text one, or a header with a null value) also gets
`header_list`, every header in record order, and `restore` prefers it. A
null-valued header is a `header_list` entry with only a `key`
(`{"key":"trace"}`) and is restored as null, not as an empty value.

Each line also has `"format_version": 2`. Lines without it (dumps from
Ferrika 0.2.0 and earlier, which left null-valued headers out) restore as
they always did. Ferrika 0.2.0 and earlier read a version 2 dump too: they
ignore the field and restore null-valued headers as empty values. `restore`
creates a missing topic only if the broker auto-creates topics.

### 12. Kafka ACL & Cluster Security Manager (`ferrika acl`)

Works on the cluster's ACLs (DescribeAcls/CreateAcls/DeleteAcls; PLAINTEXT or
SASL_PLAIN, and the connecting user needs DESCRIBE/ALTER on the cluster). Add
`--local` to draft or audit rules in `~/.ferrika/acls.json` instead.

```bash
# List all ACL bindings in pretty colorized table
ferrika acl list

# Every binding that applies to a topic (literal, prefixed and wildcard)
ferrika acl list -t "orders-v1"

# Filter ACLs by principal identity
ferrika acl list -p "User:analytics-reader"

# Output ACL bindings in JSON format for automated policy inspection
ferrika acl list --json

# Grant producer service ALLOW Write permission on specific topic
ferrika acl create -p "User:orders-producer" -o Write -t "orders-v1"

# Grant prefixed topic read access to consumer group
ferrika acl create -p "User:billing-worker" -o Read -t "billing-" --pattern-type prefixed

# Deny public host access to sensitive audit topics
ferrika acl create -p "User:*" -o All -t "audit-log" --deny -H "198.51.100.0"

# Delete the bindings for exactly this name (without -f it only previews)
ferrika acl delete -t "orders-v1" -p "User:old-service" -f

# Without a filter, delete needs --all (and still only previews without -f);
# the preview states how many bindings that is
ferrika acl delete --all
ferrika acl delete --all -f

# Run automated security audit to detect wildcards, over-permissive cluster rules, and allow/deny conflicts
ferrika acl audit

# The same commands against the local policy file
ferrika acl --local list
```

### 13. Cluster Rebalance & Partition Reassignment Planner (`ferrika reassign`)
```bash
# Spread topics evenly over brokers 1-4 (e.g. after adding broker 4). Replicas
# already on a broker within its share stay; the plan says how many move.
ferrika reassign plan -t orders-v1,payments -b 1,2,3,4 --rf 2 -o ./reassignment.json

# Decommission broker 4: only its replicas move to 1-3
ferrika reassign plan -t orders-v1,payments -b 1,2,3

# Lay every partition out afresh (leader rotation; moves much more data)
ferrika reassign plan -t orders-v1 -b 1,2,3 --from-scratch

# Offline plan for 6 partitions, without reading the cluster (always afresh)
ferrika reassign plan -t orders-v1 -b 1,2,3 -p 6 --rf 2 --json

# Dry-run simulation: Preview partition migration plan without touching the cluster
ferrika reassign execute -i ./reassignment.json

# Execute partition reassignment with a 50 MB/s replication bandwidth throttle
ferrika reassign execute -i ./reassignment.json --throttle-bytes 52428800 --execute

# Verify ongoing replica movement and ISR synchronization progress
ferrika reassign verify -i ./reassignment.json

# Generate a safe rollback plan preserving pre-migration replica layout
ferrika reassign rollback -t orders-v1,payments -o ./rollback.json
```

### 14. Topic Compaction Analyzer & State Snapshotter (`ferrika compact`)
```bash
# Analyze key deduplication efficiency, dirty ratio, and disk savings for a compacted topic
ferrika compact analyze orders-v1 -p 0 -n 5000

# Output compaction metrics in machine-readable JSON format
ferrika compact analyze orders-v1 --json

# Extract current compacted state snapshot (latest record per key) to JSON Lines (.jsonl)
ferrika compact snapshot orders-v1 -o ./orders-state.jsonl

# Export state snapshot including active delete tombstones
ferrika compact snapshot orders-v1 -o ./orders-state-with-tombstones.jsonl --include-tombstones

# Scan and list all active tombstone markers (key deletion records)
ferrika compact tombstones orders-v1 -n 100
```

### 15. Dead Letter Queue (DLQ) Manager & Poison Pill Rescuer (`ferrika dlq`)
```bash
# Inspect dead-letter messages, root cause error categorization, and origin topics
ferrika dlq inspect orders-v1-dlq -n 100

# Filter failed messages by exception type (e.g. timeout, serde, deserializ)
ferrika dlq inspect orders-v1-dlq --filter-error "timeout"

# Mask PII in keys, payload previews, headers, exception messages and the error
# breakdown (always on when a company policy enforces masking; --filter-error
# then searches the masked text)
ferrika dlq inspect orders-v1-dlq --mask-pii

# Safe dry-run redrive simulation (previews target routing without modifying cluster)
ferrika dlq redrive orders-v1-dlq

# Live redrive re-injecting failed messages back to origin topic with redrive provenance headers
ferrika dlq redrive orders-v1-dlq --execute

# Override target destination topic during redrive
ferrika dlq redrive orders-v1-dlq -t orders-v1-retry --execute

# Record progress in a consumer group on the DLQ: an offset is committed only
# after the record was delivered, so running it again continues instead of
# resending (without -g a rerun sends the same records again; --execute says so)
ferrika dlq redrive orders-v1-dlq -g redrive-orders --execute

# Export toxic/failed messages with stacktraces to JSON file for developer debugging
ferrika dlq export orders-v1-dlq -o ./failed-orders-report.json -n 500
```

### 16. Distributed Tracing & OpenTelemetry Analyzer (`ferrika trace`)
```bash
# Inspect topic messages for distributed trace headers (W3C traceparent, B3, Jaeger)
ferrika trace inspect order-events -n 50

# Filter messages by trace propagation standard
ferrika trace inspect order-events --standard w3c

# Audit distributed trace coverage compliance and detect untraced dark traffic
ferrika trace audit order-events --min-coverage 95.0

# Generate fresh, valid W3C traceparent headers for injecting into test events
ferrika trace inject -n 3
```

### 17. Topic Data Diff & Schema Drift Detector (`ferrika diff`)
```bash
# Compare key presence and content parity between two topics
ferrika diff orders-v1 orders-v2

# Sample more messages and display identical records alongside differences
ferrika diff staging.payments prod.payments -n 500 --show-identical

# Output full JSON field-level drift tree in machine-readable JSON format
ferrika diff topic-source topic-mirror --json

# For scripts: exit 1 when the topics differ, 0 when they match, 2 on errors
ferrika diff topic-source topic-mirror --exit-code
```

### 18. Kafka End-to-End Latency & Heartbeat Sentinel (`ferrika probe`)
```bash
# Measure true produce-to-consume round-trip time (RTT) with canary heartbeats
ferrika probe

# Target custom topic with 10 canary pings and 200ms intervals
ferrika probe heartbeat-v1 -c 10 -i 200

# Enforce strict SLA policy check (exits with error if P99 latency exceeds 25.0ms)
ferrika probe -c 20 --max-latency-ms 25.0

# Export probe latency distributions and jitter metrics in JSON format
ferrika probe -c 5 --json
```

### 19. Terminal dashboard (`ferrika top`, alias `ferrika tui`)

At a terminal, `top` opens a live, read-only dashboard with four views:
Overview, Topics, Consumer groups and health Findings. Keys: Tab or
Left/Right (or 1-4) switch views, Up/Down or j/k move, `/` filters by name,
`s` sorts by the next column and `S` reverses it, `r` refreshes now, `?`
shows the keys, `q` or Esc quits.

```bash
# Dashboard, refreshed every 5 s (default)
ferrika top

# Refresh every 2 s; topics start sorted by produce rate
ferrika top --interval 2 --sort-by throughput

# Printed text view instead of the dashboard (also used when stdout is not a terminal)
ferrika top --plain

# Print the text view 5 times and exit
ferrika top -i 2 -n 5

# One JSON snapshot of brokers, topics and group lag
ferrika top --json
```

### 20. Multi-Cluster Manager & Cross-Datacenter Sync Checker (`ferrika cluster`)
```bash
# Concurrently ping and benchmark health & latency across all configured cluster profiles
ferrika cluster ping

# Ping specific clusters with custom 5-second timeout and JSON output
ferrika cluster ping prod-us dr-eu --timeout-ms 5000 --json

# Compare topic inventory, partition counts, and replication factor drift between two clusters
ferrika cluster diff prod-cluster dr-cluster

# Filter topic comparison by regex/prefix and include internal topics
ferrika cluster diff prod-cluster dr-cluster --filter "orders" --include-internal

# For scripts: exit 1 when a topic is missing or drifted, 0 when in sync, 2 on errors
ferrika cluster diff prod-cluster dr-cluster --exit-code

# Generate an automated remediation plan to bring destination cluster to 100% parity
ferrika cluster reconcile-plan prod-cluster dr-cluster
```

### 21. Field-Level PII Masking & Security Auditor (`ferrika crypto`)
```bash
# Masking hides a value when its JSON key looks sensitive (password, pwd, pass,
# secret, token, api-key, authorization, credential, access_key, private_key,
# card number, cvv, ssn, ...) or the text matches a pattern: emails (also with
# Hangul), card and Korean ID/phone/account numbers, AWS keys (AKIA...), Bearer
# and JWT tokens, GitHub (ghp_), Stripe (sk_live_), Slack (xox) tokens, private
# key blocks and `Basic <base64 user:password>`. Plain prose such as
# "Basic configuration" stays readable.
# Audit topic for unmasked PII, credit cards, SSNs, JWT tokens, and cloud secrets
ferrika crypto audit orders-v1 -n 200

# CI/CD Security Gate: Fail build with non-zero exit code if any PII leak is detected
ferrika crypto audit orders-v1 -n 500 --fail-on-leak

# Export full vulnerability audit report in machine-readable JSON format
ferrika crypto audit orders-v1 --json

# Real-time streaming PII masking directly from a Kafka topic
ferrika crypto mask -t orders-v1 --strategy partial

# Pipe CLI streams through PII masking filter in shell pipelines
ferrika consume orders-v1 | ferrika crypto mask --strategy redact
```

### 22. Kafka Cluster Topology & Partition Placement Visualizer (`ferrika topology`)
```bash
# Display cluster topology, broker workload distribution, and partition placement table
ferrika topology

# Filter partition view to a specific topic
ferrika topology -t orders-v1

# Inspect only degraded Under-Replicated Partitions (URP) requiring urgent attention
ferrika topology --under-replicated-only

# Identify partitions suffering from leader election drift away from preferred leader
ferrika topology --imbalanced-only

# Export complete cluster topology graph in machine-readable JSON format
ferrika topology --json
```


---

### Exit codes

A failed command exits 1 and prints `Error: ...`; a bad argument exits 2
(clap usage errors, `audit verify`). Checks meant for scripts and CI also fail
with 1, so `&&` and `set -e` work:

| Command | Exit 1 when |
| --- | --- |
| `reassign verify` | any partition is still in progress or failed |
| `trace audit` | coverage is below `--min-coverage` (default 90%); `--json` adds `passed` and `min_coverage` |
| `probe` | no probe came back; with `--max-latency-ms`, also when any probe was lost or p99 exceeds the limit |
| `monitor lag <group>` | the consumer group does not exist (no more "0 lag" for a typo) |
| `crypto audit --fail-on-leak` | PII or a secret was found |

`diff`, `cluster diff` and `schema diff-schema` take `--exit-code` (as
`git diff --exit-code`): exit 0 when there are no differences, 1 when there
are, and 2 on any error. Without it they exit 0 unless they fail.

```bash
ferrika diff orders-v1 orders-v2 --exit-code || echo "topics differ (1) or the diff failed (2)"
```

A reader that closes the pipe (`ferrika consume ... | head`) ends the command
quietly with exit 0; with `-g` the offsets of the records it was given are
committed first.
