#!/usr/bin/env python3
"""End-to-end check of Kafka 4 group types: consumer-protocol groups (KIP-848)
and share groups (KIP-932) in `monitor lag` and `offset reset`.

librdkafka has no share consumer and Ferrika's consumers use the classic
protocol, so the groups are created with the Kafka console tools inside the
broker's container (`docker exec`). Needs a throw-away Apache Kafka 4.1+
broker with share groups enabled, for example:

    docker run -d --name ferrika-kafka4 -p 29092:29092 \\
      -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \\
      -e KAFKA_LISTENERS=PLAINTEXT://:29092,CONTROLLER://:29093 \\
      -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:29092 \\
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \\
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \\
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093 \\
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \\
      -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \\
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \\
      -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR=1 \\
      -e KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR=1 \\
      -e KAFKA_GROUP_COORDINATOR_REBALANCE_PROTOCOLS=classic,consumer,share \\
      apache/kafka:4.1.1
    docker exec ferrika-kafka4 /opt/kafka/bin/kafka-features.sh \\
      --bootstrap-server localhost:29092 upgrade --feature share.version=1

Run (Python 3 standard library only):

    python3 tools/e2e/kafka4_groups.py target/release/ferrika \\
      --broker localhost:29092 --container ferrika-kafka4
    # Docker inside WSL from Windows: --docker "wsl -e docker"

Everything the run creates (one topic, four groups) is named
<prefix><run id>-... and deleted at the end. Exit code 0 when every check
passes.
"""
import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time
import uuid

parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
parser.add_argument("binary")
parser.add_argument("--broker", default="localhost:29092", help="bootstrap servers from this machine")
parser.add_argument("--container", required=True, help="the broker's Docker container")
parser.add_argument("--inner-broker", help="bootstrap servers inside the container (default: --broker)")
parser.add_argument("--docker", default="docker", help='docker command, e.g. "wsl -e docker"')
parser.add_argument("--prefix", default="zz-")
ARGS = parser.parse_args()

RUN = f"{ARGS.prefix}{uuid.uuid4().hex[:6]}-"
INNER = ARGS.inner_broker or ARGS.broker
DOCKER = shlex.split(ARGS.docker)
HOME = tempfile.mkdtemp(prefix="ferrika-k4-")
ENV = {
    **os.environ,
    "HOME": HOME,
    "USERPROFILE": HOME,
    "FERRIKA_CONFIG_DIR": os.path.join(HOME, ".ferrika"),
    "FERRIKA_SECRET_STORE": "file",
    "NO_COLOR": "1",
    # Git Bash on Windows would rewrite /opt/... paths for docker exec.
    "MSYS_NO_PATHCONV": "1",
}
results = []


def run(args, timeout=60, stdin=None):
    p = subprocess.run([ARGS.binary, "-b", ARGS.broker, *args], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=timeout, env=ENV,
                       input=stdin)
    return p.returncode, p.stdout, p.stderr


def kafka_tool(script, *args, detach=False, timeout=90):
    """Runs a Kafka script in the container; `detach` leaves it running."""
    cmd = f"/opt/kafka/bin/{script} --bootstrap-server {INNER} " + " ".join(map(shlex.quote, args))
    exec_args = ["exec", "-d"] if detach else ["exec"]
    return subprocess.run([*DOCKER, *exec_args, ARGS.container, "bash", "-c", cmd],
                          capture_output=True, text=True, timeout=timeout, env=ENV)


def check(name, ok, detail=""):
    results.append(bool(ok))
    # ASCII only: table borders do not print on every Windows console code page.
    detail = detail[-300:].encode("ascii", "replace").decode()
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail}]" if detail and not ok else ""),
          flush=True)


def overview():
    rc, out, err = run(["-f", "json", "monitor", "lag"])
    try:
        return {g["group_id"]: g for g in json.loads(out)}
    except ValueError:
        return {"error": out + err}


def wait_for(predicate, seconds=40):
    deadline = time.time() + seconds
    while time.time() < deadline:
        groups = overview()
        if predicate(groups):
            return groups
        time.sleep(2)
    return overview()


topic = f"{RUN}orders"
classic, consumer_idle, consumer_live, share = (
    f"{RUN}classic", f"{RUN}consumer-idle", f"{RUN}consumer-live", f"{RUN}share")


def scenarios():
    rc, out, err = run(["topics", "create", topic, "-p", "3"])
    check("topic created", rc == 0, out + err)
    for i in range(30):
        run(["produce", topic, "-k", f"k{i}", "-m", f"v{i}"])

    run(["consume", topic, "-b", "-n", "10", "-t", "8000", "-g", classic])
    kafka_tool("kafka-console-consumer.sh", "--topic", topic, "--group", consumer_idle,
               "--consumer-property", "group.protocol=consumer", "--from-beginning",
               "--max-messages", "10")
    # Members that stay while the checks run; `timeout` ends them in any case.
    kafka_tool("kafka-console-consumer.sh", "--topic", topic, "--group", consumer_live,
               "--consumer-property", "group.protocol=consumer", "--from-beginning",
               "--timeout-ms", "180000", detach=True)
    kafka_tool("kafka-console-share-consumer.sh", "--topic", topic, "--group", share,
               "--timeout-ms", "180000", detach=True)

    groups = wait_for(lambda g: g.get(consumer_live, {}).get("active_members") == 1
                      and g.get(share, {}).get("active_members") == 1)
    expect = {
        classic: ("classic", "Empty", 0),
        consumer_idle: ("consumer", "Empty", 0),
        consumer_live: ("consumer", "Stable", 1),
        share: ("share", "Stable", 1),
    }
    for group, (kind, state, members) in expect.items():
        g = groups.get(group, {})
        got = (g.get("group_type"), g.get("state"), g.get("active_members"))
        check(f"overview: {group[len(RUN):]} is {kind}, {state}, {members} member(s)",
              got == (kind, state, members), f"{got} {groups.get('error', '')}")
    check("overview: the idle consumer-protocol group has lag",
          groups.get(consumer_idle, {}).get("total_lag", 0) > 0, str(groups.get(consumer_idle)))

    rc, out, err = run(["monitor", "lag"])
    row = next((line for line in out.splitlines() if share in line), "")
    check("overview table: TYPE column, no lag for the share group",
          "TYPE" in out and "share" in row and row.rstrip(" │").endswith("-"), out + err)

    rc, out, err = run(["-f", "json", "monitor", "lag", share])
    try:
        detail = json.loads(out)
    except ValueError:
        detail = None
    if not isinstance(detail, dict):
        detail = {}
    check("monitor lag <share group>: type, state and member",
          detail.get("type") == "share" and detail.get("state") == "Stable"
          and len(detail.get("members", [])) == 1, out + err)
    check("monitor lag <share group>: partitions of the topic",
          {p.get("topic") for p in detail.get("partitions", [])} <= {topic}, out + err)

    rc, out, err = run(["-f", "json", "monitor", "lag", consumer_idle])
    try:
        lag = sum(p["lag"] for p in json.loads(out))
    except (ValueError, KeyError, TypeError):
        lag = -1
    check("monitor lag <consumer-protocol group>: committed offsets and lag", lag > 0, out + err)

    rc, out, err = run(["offset", "reset", consumer_live, "--topic", topic, "--to-earliest",
                        "--execute"], stdin="")
    check("offset reset refuses a consumer-protocol group with members",
          rc != 0 and "Stable with 1 member" in out + err, out + err)

    for args in (["--execute"], []):
        rc, out, err = run(["offset", "reset", share, "--topic", topic, "--to-earliest", *args],
                           stdin="")
        check(f"offset reset {'--execute' if args else 'dry run'} refuses a share group",
              rc != 0 and "is a share group" in out + err, out + err)

    rc, out, err = run(["offset", "reset", consumer_idle, "--topic", topic, "--to-latest",
                        "--execute"], stdin="")
    check("offset reset moves an empty consumer-protocol group", rc == 0, out + err)
    rc, out, err = run(["-f", "json", "monitor", "lag", consumer_idle])
    try:
        lag = sum(p["lag"] for p in json.loads(out))
    except (ValueError, KeyError, TypeError):
        lag = -1
    check("... and its lag is 0 afterwards", lag == 0, out + err)


def cleanup():
    subprocess.run([*DOCKER, "exec", ARGS.container, "pkill", "-f", RUN],
                   capture_output=True, env=ENV)
    groups = [classic, consumer_idle, consumer_live, share]
    # Members leave after their session times out.
    wait_for(lambda g: all(g.get(x, {}).get("active_members", 0) == 0 for x in groups), 60)
    run(["offset", "delete-group", "-y", *groups])
    run(["topics", "delete", topic, "-y"])
    left = [g for g in overview() if g.startswith(RUN)]
    print(f"\ncleanup: groups left {left}")
    return not left


print(f"kafka4 groups: binary={ARGS.binary} broker={ARGS.broker} run={RUN}\n")
try:
    scenarios()
finally:
    clean = cleanup()
check("cleanup deletes the groups of this run", clean)
print(f"{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
