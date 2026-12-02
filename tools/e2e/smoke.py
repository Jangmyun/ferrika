#!/usr/bin/env python3
"""End-to-end smoke test of a Ferrika binary against a real Kafka broker.

Unit tests cannot catch regressions that only show against a live broker or a
hostile peer: decoder bombs from a Schema Registry, panics on non-ASCII text,
repeated headers across dump/restore, closed pipes, zstd support, exit codes
and accidental topic auto-creation. This script runs the CLI for each case.

Start a throw-away broker first (KRaft, single node, no auth):

    docker run -d --name ferrika-kafka-test -p 9092:9092 apache/kafka:3.9.0

Run (needs only the Python 3 standard library):

    cargo build --release -p ferrika-cli
    python3 tools/e2e/smoke.py                       # target/release/ferrika, localhost:9092
    python3 tools/e2e/smoke.py path/to/ferrika --broker host:9092 --prefix zz-

Isolation: every topic and consumer group is named <prefix><run id>-..., so
several runs and other topics on the broker do not interfere. Everything the
run created is deleted at the end (topics and consumer groups), even after a
failure. Each ferrika call runs with a 4 GB address-space limit, so a decoder
regression cannot exhaust the machine's memory. Exit code 0 when every check
passes, 1 when any fails.

Use a test broker only: the script creates and deletes topics.
"""
import argparse
import http.server
import json
import os
import re

try:
    import resource  # POSIX only: caps the binary's memory below
except ImportError:
    resource = None
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
parser.add_argument("binary", nargs="?", default=str(ROOT / "target" / "release" / "ferrika"))
parser.add_argument("--scan-binary", help="optional path to the ferrika-core topic_scan example")
parser.add_argument("--broker", default="localhost:9092", help="bootstrap servers (default localhost:9092)")
parser.add_argument("--prefix", default="zz-", help="name prefix of everything the run creates (default zz-)")
ARGS = parser.parse_args()

F = ARGS.binary
BROKER = ARGS.broker
RUN = f"{ARGS.prefix}{uuid.uuid4().hex[:6]}-"  # unique per run
results = []


def limit():
    resource.setrlimit(resource.RLIMIT_AS, (4 << 30, 4 << 30))


# Without `resource` (Windows) the binary runs without the memory cap.
LIMIT = limit if resource else None


def run(args, env=None, timeout=30, stdin=None, broker=True):
    e = dict(os.environ)
    # Every command runs against a throwaway home: the test must never write
    # to the user's own ~/.ferrika (audit log, history, profiles) or to the
    # OS credential store.
    e.update(ISOLATED)
    if env:
        e.update(env)
    cmd = [F] + (["-b", BROKER] if broker else []) + args
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                           timeout=timeout, env=e, input=stdin, preexec_fn=LIMIT)
        return p.returncode, p.stdout + p.stderr
    except subprocess.TimeoutExpired as ex:
        out = (ex.stdout or b"") + (ex.stderr or b"")
        if isinstance(out, bytes):
            out = out.decode(errors="replace")
        return "timeout", out


def check(name, ok, detail=""):
    results.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail}]" if detail and not ok else ""), flush=True)


def crashed(rc):
    # POSIX signals, and Windows' access violation / stack overflow / abort.
    return rc in (-6, -11, 134, 137, -9, "timeout", 0xC0000005, 0xC00000FD, 0xC0000409)


def tail(s, n=240):
    return s[-n:].replace("\n", " | ")


def topic(name):
    t = f"{RUN}{name}"
    run(["topics", "create", t])
    return t


def consume(t, n=1, extra=(), timeout_ms=8000):
    """Read from the beginning with a throw-away group; returns (rc, output)."""
    return run(["consume", t, "-b", "-n", str(n), "-t", str(timeout_ms), "-g", f"{t}-g", *extra], timeout=40)


def java_partition(key, partitions):
    """The partition the Java client picks for `key`: Kafka's
    Utils.toPositive(Utils.murmur2(key)) % partitions."""
    data = key.encode("utf-8")
    m, h = 0x5BD1E995, (0x9747B28C ^ len(data)) & 0xFFFFFFFF
    for i in range(0, len(data) - len(data) % 4, 4):
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> 24
        h = ((h * m) & 0xFFFFFFFF) ^ ((k * m) & 0xFFFFFFFF)
    rest = data[len(data) - len(data) % 4:]
    if len(rest) == 3:
        h ^= rest[2] << 16
    if len(rest) >= 2:
        h ^= rest[1] << 8
    if rest:
        h = ((h ^ rest[0]) * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return (h & 0x7FFFFFFF) % partitions



def pb_varint(v):
    out = bytearray()
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def pb_int(field, v):
    """A varint field (wire type 0)."""
    return pb_varint(field << 3) + pb_varint(v)


def pb_bytes(field, b):
    """A length-delimited field (wire type 2)."""
    return pb_varint(field << 3 | 2) + pb_varint(len(b)) + b


def jsonl_lines(out):
    """The JSON objects among the output lines (status lines are skipped)."""
    records = []
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                records.append(json.loads(line))
            except ValueError:
                pass
    return records

def produced_partition(out):
    try:
        return json.loads(out[out.index("{"):])["partition"]
    except (ValueError, KeyError, TypeError):
        return None


# --- fake Schema Registry returning hostile schemas ---------------------
def avro_bomb():
    # R0 = {a: R1, b: R1}, ... 40 levels: 2^40 decode nodes from zero bytes.
    node = {"type": "record", "name": "R39", "fields": []}
    for i in range(38, -1, -1):
        node = {"type": "record", "name": f"R{i}",
                "fields": [{"name": "a", "type": node}, {"name": "b", "type": f"R{i+1}"}]}
    return json.dumps(node)


SCHEMAS = {
    1: {"schema": avro_bomb()},
    2: {"schema": 'syntax = "proto3";\n' + "message M{" * 20000, "schemaType": "PROTOBUF"},
    3: {"a": 1},
}


class Registry(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        last = self.path.split("?")[0].rstrip("/").split("/")[-1]
        sid = int(last) if last.isdigit() else 0
        body = json.dumps(SCHEMAS.get(sid, {"error_code": 40403})).encode()
        self.send_response(200 if sid in SCHEMAS else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Registry)
threading.Thread(target=srv.serve_forever, daemon=True).start()
REG = f"http://127.0.0.1:{srv.server_address[1]}"
tmp = Path(tempfile.mkdtemp(prefix="ferrika-smoke-"))
_iso_home = tmp / "isolated-home"
_iso_home.mkdir()
ISOLATED = {
    "HOME": str(_iso_home),
    # On Windows USERPROFILE comes before HOME.
    "USERPROFILE": str(_iso_home),
    "FERRIKA_CONFIG_DIR": str(_iso_home / ".ferrika"),
    "FERRIKA_SECRET_STORE": "file",
}


def scenarios():
    # --- multi-topic selection -------------------------------------------
    selected = [topic(f"multi-{i}") for i in range(3)]
    for i, name in enumerate(selected):
        run(["produce", name, "-m", f"multi-record-{i}"])
    group = f"{RUN}multi-group"
    rc, out = run(["consume", *selected, "-b", "-n", "3", "-t", "10000", "-g", group], timeout=40)
    check("multi-topic named read and group commit", rc == 0 and all(f"multi-record-{i}" in out for i in range(3)), f"rc={rc} {tail(out)}")
    if ARGS.scan_binary:
        cli_rc, cli_out = run(["-f", "json", "consume", *selected, "-b", "-n", "3", "-t", "10000"])
        env = dict(os.environ)
        env.update(ISOLATED)
        scan = subprocess.run([ARGS.scan_binary, BROKER, *selected], capture_output=True,
                              text=True, encoding="utf-8", errors="replace", env=env, timeout=40)
        identity = lambda r: (r["topic"], r["partition"], r["offset"])
        cli_records = {identity(r) for r in jsonl_lines(cli_out)}
        scan_records = {identity(r) for r in jsonl_lines(scan.stdout)}
        counts = {f"{name} 1 1" for name in selected}
        check("library scan matches CLI across three topics",
              cli_rc == 0 and scan.returncode == 0 and len(scan_records) == 3
              and scan_records == cli_records and counts.issubset(set(scan.stderr.splitlines())),
              f"cli={cli_rc} scan={scan.returncode} {tail(scan.stderr)}")
    for label, selector in (("regex", ["--topics-regex", "^" + re.escape(RUN) + "multi-[0-2]$"]),
                            ("group", ["--topics-of-group", group])):
        rc, out = run(["-f", "json", "consume", *selector, "-b", "-n", "3", "-t", "10000"], timeout=40)
        records = jsonl_lines(out)
        check(f"multi-topic {label} selects records from all topics",
              rc == 0 and {r.get("topic") for r in records} == set(selected), f"rc={rc} {tail(out)}")

    t = topic("columns")
    run(["produce", t, "-m", '{"amount":42,"items":[1,2]}'])
    rc, out = run(["-f", "json", "consume", t, "-b", "-n", "1", "-t", "8000", "--columns", "$.amount as amount,len($.items) as count"], timeout=40)
    records = jsonl_lines(out)
    check("consume evaluates selected columns", rc == 0 and len(records) == 1 and records[0].get("columns") == {"amount": 42, "count": 2}, f"rc={rc} {tail(out)}")

    run(["produce", t, "-m", '{"amount":7,"items":[]}'])
    rc, out = run(["-f", "csv", "consume", t, "-b", "-n", "2", "-t", "8000", "-g", f"{t}-sorted", "--columns", "$.amount as amount", "--sort-by", "amount:desc"], timeout=40)
    check("consume sorts CSV columns with a consumer group", rc == 0 and "amount\n42\n7" in out.replace("\r\n", "\n"), f"rc={rc} {tail(out)}")

    # --- hostile decoder input ------------------------------------------
    for sid, label in ((1, "avro fan-out bomb"), (2, "protobuf deep nesting")):
        t = topic(f"dec{sid}")
        run(["generate", t, "-n", "1", "-r", "100", "--schema-id", str(sid)])
        rc, out = run(["consume", t, "-b", "-n", "1", "-t", "6000", "-g", f"{t}-g", "-D", "-S", REG], timeout=40)
        check(f"{label}: no crash", not crashed(rc), f"rc={rc} {tail(out)}")

    rc, out = run(["schema", "get", "3", "-S", REG])
    check("registry 200 without a schema is an error", rc != 0 and not crashed(rc), f"rc={rc} {tail(out)}")

    # --- poison records in --where ----------------------------------------
    t = topic("poison")
    # Schema 4: the registry answers 404 / 40403, so the record is poison.
    run(["generate", t, "-n", "1", "-r", "100", "--schema-id", "4"])
    run(["produce", t, "-m", "plain"])
    rc, out = run(["-f", "json", "consume", t, "-b", "-n", "2", "-t", "6000", "-D", "-S", REG, "-W", "decode_error"], timeout=40)
    check("consume --where decode_error keeps the record whose schema the registry does not have",
          rc == 0 and out.count('"offset"') == 1 and "plain" not in out, f"rc={rc} {tail(out)}")
    rc, out = run(["consume", t, "-b", "-n", "2", "-t", "6000", "-D", "-S", REG, "-W", "not decode_error"], timeout=40)
    check("consume --where 'not decode_error' keeps the plain record",
          rc == 0 and "plain" in out and "lookup failed" not in out, f"rc={rc} {tail(out)}")

    # --- panics on multibyte text ---------------------------------------
    t = topic("akia")
    run(["produce", t, "-m", '{"memo":"AKIA가나다라마바사아자"}'])
    rc, out = run(["crypto", "audit", t], timeout=40)
    check("crypto audit: AKIA + Hangul does not panic", not crashed(rc), f"rc={rc} {tail(out)}")

    t = topic("orders-dlq")
    run(["produce", t, "-m", "x", "-H", "x-exception-message:a" + "가나다라마바사아자차카타파하" * 3])
    rc, out = run(["dlq", "inspect", t], timeout=40)
    check("dlq inspect: long Hangul message does not panic", not crashed(rc), f"rc={rc} {tail(out)}")
    t = topic("pii-dlq")
    run(["produce", t, "-k", "kim@example.com", "-m", '{"email":"kim@example.com"}',
         "-H", "x-exception-message:bad contact kim@example.com"])
    rc, out = run(["dlq", "inspect", t, "--json"], timeout=40)
    check("dlq inspect shows the record unmasked by default", rc == 0 and "kim@example.com" in out, f"rc={rc} {tail(out)}")
    rc, out = run(["dlq", "inspect", t, "--json", "--mask-pii"], timeout=40)
    check("dlq inspect --mask-pii hides the e-mail everywhere",
          rc == 0 and "kim@example.com" not in out and '"total_messages": 1' in out, f"rc={rc} {tail(out)}")

    # --- masking --------------------------------------------------------
    rc, masked = run(["crypto", "mask"], broker=False, timeout=20, stdin=json.dumps({
        "api-key": "AbCdEf123456", "pwd": "p4ss", "email": "홍길동@회사.kr", "title": "Basic configuration"}) + "\n")
    check("mask: hyphen api-key hidden", "AbCdEf123456" not in masked, masked[:200])
    check("mask: pwd hidden", "p4ss" not in masked, masked[:200])
    check("mask: Hangul email hidden", "홍길동@회사.kr" not in masked, masked[:200])
    check("mask: ordinary 'Basic configuration' kept", "Basic configuration" in masked, masked[:200])

    # --- repeated headers: dump -> restore -> diff ----------------------
    t, t2 = topic("hdr"), topic("hdr2")
    run(["produce", t, "-m", "v", "-H", "a:1", "-H", "a:2", "-H", "b:3"])
    run(["produce", t, "-m", "w", "-k", "k1", "-H", "c:4"])
    rc, out = consume(t, extra=["--show-headers"])
    check("consume shows repeated headers in order", "a=1, a=2, b=3" in out, tail(out))
    dump = tmp / "d.jsonl"
    rc, out = run(["dump", t, "-b", "-o", str(dump)], timeout=40)
    lines = dump.read_text().splitlines() if dump.exists() else []
    check("dump writes both records", rc == 0 and len(lines) == 2, f"rc={rc} lines={len(lines)} {tail(out)}")
    rc, out = run(["restore", t2, "-i", str(dump)], timeout=40)
    check("restore succeeds", rc == 0, f"rc={rc} {tail(out)}")
    rc, out = consume(t2, extra=["--show-headers"])
    check("dump/restore keeps repeated headers", "a=1, a=2, b=3" in out, tail(out))
    rc, out = run(["diff", t, t2, "--json"], timeout=40)
    check("diff: dumped and restored topics are identical", rc == 0 and not differing(out), f"rc={rc} {tail(out)}")
    t3 = topic("hdr3")
    run(["produce", t3, "-m", "changed", "-k", "k1"])
    rc, out = run(["diff", t, t3, "--json"], timeout=40)
    check("diff: different topics are reported as different", differing(out), f"rc={rc} {tail(out)}")

    # --- mirror to the same topic ---------------------------------------
    rc, out = run(["mirror", t, t, "-n", "1"], timeout=20)
    check("mirror to the same topic is refused", rc == 1 and "same topic" in out, f"rc={rc} {tail(out)}")

    # --- mirror --group resumes after its committed offset ----------------
    src, dst = topic("msrc"), topic("mdst")
    for i in range(3):
        run(["produce", src, "-m", f"rec{i}"])
    rc, out = run(["mirror", src, dst, "-g", f"{src}-g", "-b", "-n", "3"], timeout=60)
    check("mirror --group copies the records", rc == 0, f"rc={rc} {tail(out)}")
    run(["produce", src, "-m", "rec3"])
    # -b again: the committed offset wins, so only the new record is copied.
    rc, out = run(["mirror", src, dst, "-g", f"{src}-g", "-b", "-n", "1"], timeout=60)
    _, copied = consume(dst, n=10, timeout_ms=5000)
    got = sorted(re.findall(r"\brec\d\b", copied))
    check("mirror --group resumes after the committed offset",
          rc == 0 and got == ["rec0", "rec1", "rec2", "rec3"], f"rc={rc} got={got} {tail(out)}")

    # --- transform --to-timestamp stops at the first later record ----------
    src, dst = topic("tsrc"), topic("tdst")
    for i in range(3):
        run(["produce", src, "-m", f"early{i}"])
    time.sleep(1.5)
    bound = int(time.time() * 1000)
    time.sleep(1.5)
    for i in range(2):
        run(["produce", src, "-m", f"late{i}"])
    rc, out = run(["transform", src, "--to", dst, "-b", "--to-timestamp", str(bound), "--execute"], timeout=60)
    _, copied = consume(dst, n=10, timeout_ms=5000)
    got = sorted(re.findall(r"\b(?:early|late)\d\b", copied))
    check("transform --to-timestamp copies only records up to the bound and stops",
          rc == 0 and got == ["early0", "early1", "early2"], f"rc={rc} got={got} {tail(out)}")

    # --- dlq redrive continues where the last run stopped ----------------
    dlq, out_t = topic("dlq"), topic("dlqout")
    for i in range(5):
        run(["produce", dlq, "-m", f"bad{i}"])
    rc, out = run(["dlq", "redrive", dlq, "-t", out_t, "-n", "3", "--execute", "--json"], timeout=60)
    try:
        first = json.loads(out[out.index("{"):])
    except ValueError:
        first = {}
    nxt = first.get("next_from_offset") or []
    check("dlq redrive sends the first 3 and says where to continue",
          rc == 0 and first.get("published") == 3 and nxt, f"rc={rc} {tail(out)}")
    args = [a for o in nxt for a in ("--from-offset", o)]
    rc, out = run(["dlq", "redrive", dlq, "-t", out_t, "-n", "10", *args, "--execute", "--json"], timeout=60)
    _, copied = consume(out_t, n=10, timeout_ms=5000)
    got = sorted(re.findall(r"\bbad\d\b", copied))
    check("dlq redrive --from-offset sends the rest, nothing twice",
          rc == 0 and got == [f"bad{i}" for i in range(5)], f"rc={rc} got={got} {tail(out)}")

    # --- audit filters ----------------------------------------------------
    rc, out = run(["-f", "json", "audit", "--source", "cli", "-n", "200"], broker=False)
    check("audit --source cli lists this run's changes", rc == 0 and RUN in out, f"rc={rc} {tail(out)}")
    rc, out = run(["-f", "json", "audit", "--source", "gui", "-n", "200"], broker=False)
    check("audit --source gui leaves out CLI entries", rc == 0 and RUN not in out, f"rc={rc} {tail(out)}")

    # --- audit result lines of record writes ------------------------------
    t = topic("audit-result")
    run(["produce", t, "-m", "x"])
    # A broker that is not there: the produce fails after --timeout.
    run(["-b", "127.0.0.1:1", "--timeout", "3", "produce", t, "-m", "y"], broker=False, timeout=60)
    rc, out = run(["-f", "json", "audit", "--source", "cli", "-n", "200"], broker=False)
    try:
        mine = [(e["outcome"], e["ok"]) for e in json.loads(out) if e.get("target") == t]
    except ValueError:
        mine = []
    check("audit: produce writes a result line after its request",
          ("finished without error", True) in mine and ("requested", True) in mine, f"rc={rc} {mine}")
    check("audit: a failed produce is recorded as failed, without the error text",
          ("failed (see the command's output)", False) in mine, f"{mine}")

    # --- empty environment variables mean not set --------------------------
    rc, out = run(["topics", "list"], env={"FERRIKA_PROFILE": ""})
    check("FERRIKA_PROFILE= (empty) is ignored", rc == 0 and "does not exist" not in out, f"rc={rc} {tail(out)}")

    # --- shell completion -------------------------------------------------
    rc, out = run(["completions", "bash"], broker=False)
    check("completions bash names the commands and new options",
          rc == 0 and "mirror" in out and "--from-scratch" in out, f"rc={rc} {tail(out)}")

    # --- consume --offset beyond the end --------------------------------
    t = topic("off")
    run(["produce", t, "-m", "a"])
    run(["produce", t, "-m", "b"])
    rc, out = run(["consume", t, "--offset", "99999", "-t", "3000", "-g", f"{t}-g"], timeout=30)
    check("consume --offset past the end warns and reads 0 records",
          rc == 0 and "past the end" in out and "Consumed 0" in out, f"rc={rc} {tail(out)}")

    # --- offset reset --shift-by with the largest value -----------------
    rc, out = run(["offset", "reset", f"{t}-g", "-t", t, "--shift-by", "9223372036854775807"])
    check("offset reset --shift-by i64::MAX clamps to the end (dry run)",
          rc == 0 and not crashed(rc) and re.search(r"0 \.\. 2\s+┆\s+2\b", out) is not None, f"rc={rc} {tail(out)}")
    rc, out = run(["offset", "reset", f"{t}-g", "-t", t, "--shift-by", "-9223372036854775808"])
    check("offset reset --shift-by i64::MIN clamps to the start (dry run)",
          rc == 0 and re.search(r"0 \.\. 2\s+┆\s+0\b", out) is not None, f"rc={rc} {tail(out)}")

    # --- bad filters and dates ------------------------------------------
    rc, out = run(["consume", t, "--header-filter", "nocolon", "-t", "2000", "-g", f"{t}-g2"])
    check("invalid --header-filter is refused", rc == 1 and "KEY:VALUE" in out, f"rc={rc} {tail(out)}")
    rc, out = run(["topics", "histogram", t, "--from", "2026-02-30"])
    check("--from 2026-02-30 (no such day) is refused with a usage error", rc == 2 and "not a time" in out, f"rc={rc} {tail(out)}")

    # --- dlq redrive onto itself ----------------------------------------
    d = topic("x-dlq")
    run(["produce", d, "-m", "poison"])
    rc, out = run(["dlq", "redrive", d, "-t", d, "--execute"])
    rc2, out2 = consume(d)
    check("dlq redrive -t <itself> is refused and writes nothing", rc == 1 and "itself" in out and out2.count("poison") == 1,
          f"rc={rc} {tail(out)} / {tail(out2)}")

    # --- local ACL deletion only removes the named binding --------------
    home = tmp / "home"
    home.mkdir()
    # USERPROFILE too: on Windows it comes before HOME, and the test must not
    # touch the user's own ~/.ferrika.
    env = {"HOME": str(home), "USERPROFILE": str(home), "FERRIKA_CONFIG_DIR": str(home / ".ferrika"),
           "FERRIKA_SECRET_STORE": "file"}
    run(["acl", "create", "--local", "-p", "User:x", "-o", "Read", "-t", "*"], env=env, broker=False)
    run(["acl", "create", "--local", "-p", "User:x", "-o", "Read", "-t", "billing"], env=env, broker=False)
    run(["acl", "delete", "--local", "-p", "User:x", "-t", "billing", "-f"], env=env, broker=False)
    rc, out = run(["acl", "list", "--local", "--json"], env=env, broker=False)
    try:
        # A fresh local file holds seed bindings (host "*", billing-service...):
        # compare only the bindings of the principal this test created.
        mine = [b for b in json.loads(out) if b.get("principal") == "User:x"]
        names = sorted(b.get("resource_name") for b in mine)
        check("acl --local delete keeps only the wildcard binding of User:x", names == ["*"], f"bindings={names}")
    except ValueError:
        check("acl --local list --json is valid JSON", False, tail(out))

    # --- exit codes and input validation --------------------------------
    p = topic("p")
    rc, out = run(["monitor", "lag", f"{RUN}no-such-group"])
    check("monitor lag on a missing group fails (1)", rc == 1, f"rc={rc} {tail(out)}")
    rc, out = run(["history", "-n", "0"], broker=False)
    check("history -n 0 refused (2)", rc == 2, f"rc={rc}")
    rc, out = run(["quota", "set", "--client-id", "zz", "--key", "producer_byte_rate", "--value", "NaN"])
    check("quota NaN refused (2)", rc == 2, f"rc={rc}")
    rc, out = run(["reassign", "plan", "-t", p, "-b", "1,1,1", "--rf", "2"])
    check("reassign duplicate brokers refused", rc != 0 and not crashed(rc), f"rc={rc} {tail(out)}")
    rc, out = run(["reassign", "plan", "-t", p, "-b", "1", "-p", "100000000"])
    check("reassign absurd partition count refused", rc != 0 and not crashed(rc), f"rc={rc} {tail(out)}")

    # --- no auto-creation of topics -------------------------------------
    ghost = f"{RUN}ghost"
    rc, out = run(["topics", "describe", ghost])
    check("describe missing topic fails", rc == 1, f"rc={rc} {tail(out)}")
    run(["consume", ghost, "-b", "-t", "2000", "-g", f"{ghost}-g"], timeout=30)
    run(["topics", "histogram", ghost], timeout=30)
    time.sleep(1)
    check("missing topic is not auto-created by describe/consume/histogram", ghost not in topic_names(), "topic exists")

    # --- zstd -----------------------------------------------------------
    z = f"{RUN}zstd"
    rc, out = run(["bench", "produce", z, "-c", "zstd", "-n", "5000"], timeout=60)
    check("bench produce -c zstd works", rc == 0 and "libzstd" not in out, f"rc={rc} {tail(out)}")

    # --- partitioner ----------------------------------------------------
    pt = f"{RUN}partitioner"
    run(["topics", "create", pt, "-p", "6"])
    keys = ["order-1", "order-2", "user-42", "beta", "gamma", "k", "0", "주문-7"]
    placed = {k: produced_partition(run(["-f", "json", "--partitioner", "murmur2_random",
                                         "produce", pt, "-k", k, "-m", "v"])[1]) for k in keys}
    expected = {k: java_partition(k, 6) for k in keys}
    check("--partitioner murmur2_random places keys like the Java client", placed == expected,
          f"got={placed} java={expected}")
    rc, out = run(["--partitioner", "java", "topics", "list"])
    check("unknown --partitioner is a usage error (2)", rc == 2 and "murmur2_random" in out, f"rc={rc} {tail(out)}")

    # --- Opt-in automatic MessagePack and XML decoding -------------------
    import base64
    fmt_topic = topic("formats")
    fmt_raw = tmp / "formats.jsonl"
    fmt_payloads = [bytes([0x81, 0xa1, 0x61, 0x01]), b"<order><id>1</id></order>"]
    fmt_raw.write_text("".join(json.dumps({"topic": fmt_topic, "partition": 0, "offset": i,
                                         "payload_base64": base64.b64encode(payload).decode()}) + "\n"
                               for i, payload in enumerate(fmt_payloads)))
    rc, out = run(["restore", fmt_topic, "-i", str(fmt_raw)], timeout=40)
    check("formats: restore binary and XML records", rc == 0, f"rc={rc} {tail(out)}")
    rc, out = run(["-f", "json", "consume", fmt_topic, "-b", "-n", "2", "-t", "8000",
                   "--value-format", "auto"], timeout=40)
    recs = jsonl_lines(out)
    check("formats: auto detects MessagePack and XML", rc == 0 and len(recs) == 2
          and recs[0].get("detected_format") == "msgpack" and recs[0].get("decoded") == {"a": 1}
          and recs[1].get("detected_format") == "xml" and recs[1].get("decoded") == fmt_payloads[1].decode(),
          f"rc={rc} {tail(out, 600)}")

    # --- Protobuf from local .proto files, no Schema Registry ------------
    import base64
    protos = tmp / "protos"
    (protos / "shop" / "common").mkdir(parents=True)
    (protos / "shop" / "v1").mkdir(parents=True)
    (protos / "shop" / "common" / "money.proto").write_text(
        'syntax = "proto3";\npackage shop.common;\n'
        'enum Currency { CURRENCY_UNSPECIFIED = 0; KRW = 1; }\n'
        'message Money { int64 units = 1; Currency currency = 2; }\n')
    order_proto = protos / "shop" / "v1" / "order.proto"
    order_proto.write_text(
        'syntax = "proto3";\npackage shop.v1;\nimport "shop/common/money.proto";\n'
        'message OrderKey { string id = 1; }\n'
        'message Order {\n  string id = 1;\n  shop.common.Money total = 2;\n'
        '  repeated Line lines = 3;\n  map<string, string> tags = 4;\n'
        '  oneof payment { string card = 5; bool cash = 6; }\n'
        '  message Line { string sku = 1; uint32 qty = 2; }\n}\n')
    order = (pb_bytes(1, b"o-1") + pb_bytes(2, pb_int(1, 1500) + pb_int(2, 1))
             + pb_bytes(3, pb_bytes(1, b"A-1") + pb_int(2, 2)) + pb_bytes(3, pb_bytes(1, b"B-2"))
             + pb_bytes(4, pb_bytes(1, b"channel") + pb_bytes(2, b"web")) + pb_int(6, 1))
    expected = {"id": "o-1", "total": {"units": 1500, "currency": "KRW"},
                "lines": [{"sku": "A-1", "qty": 2}, {"sku": "B-2"}],
                "tags": {"channel": "web"}, "cash": True}
    key = pb_bytes(1, b"o-1")
    pt = topic("proto")
    raw = tmp / "proto.jsonl"
    payloads = [order, bytes([0, 0, 0, 0, 7, 0]) + order]  # plain, Confluent wire format
    raw.write_text("".join(json.dumps({"topic": pt, "partition": 0, "offset": i,
                                       "key_base64": base64.b64encode(key).decode(),
                                       "payload_base64": base64.b64encode(p).decode()}) + "\n"
                           for i, p in enumerate(payloads)))
    rc, out = run(["restore", pt, "-i", str(raw)], timeout=40)
    check("protobuf: restore raw protobuf records", rc == 0, f"rc={rc} {tail(out)}")
    proto_flags = ["--proto-file", str(order_proto), "--proto-include", str(protos)]
    rc, out = run(["-f", "json", "consume", pt, "-b", "-n", "2", "-t", "8000", *proto_flags,
                   "--value-proto-type", "shop.v1.Order", "--key-proto-type", "OrderKey"], timeout=40)
    recs = jsonl_lines(out)
    check("protobuf: consume --proto-file decodes plain and wire-format values",
          rc == 0 and len(recs) == 2 and all(r.get("decoded") == expected for r in recs),
          f"rc={rc} {tail(out, 600)}")
    check("protobuf: keys decode with --key-proto-type",
          len(recs) == 2 and all(r.get("decoded_key") == {"id": "o-1"} for r in recs),
          f"{recs[:1]}")
    rc, out = run(["consume", pt, "-b", "-n", "1", "-t", "8000", *proto_flags,
                   "--value-proto-type", "shop.v1.Order", "--proto-wire-header", "confluent",
                   "-W", '$.total.currency == "KRW" && $.cash'], timeout=40)
    check("protobuf: --where sees decoded fields; confluent header mode",
          rc == 0 and "PROTOBUF shop.v1.Order (local)" in out and '"A-1"' in out, f"rc={rc} {tail(out, 400)}")
    rc, out = run(["consume", pt, "-b", "-n", "1", "-t", "6000", *proto_flags,
                   "--value-proto-type", "shop.v1.Nope"], timeout=40)
    check("protobuf: an unknown message type is an error", rc not in (0, "timeout") and not crashed(rc)
          and "shop.v1.Nope" in out, f"rc={rc} {tail(out)}")

    # A fixed prefix, and the topic rule kept in the profile (consume -D).
    st = topic("proto-skip")
    raw.write_text(json.dumps({"topic": st, "partition": 0, "offset": 0,
                               "payload_base64": base64.b64encode(b"XY" + order).decode()}) + "\n")
    run(["restore", st, "-i", str(raw)], timeout=40)
    rc, out = run(["profile", "add", "proto-e2e", "-b", BROKER], broker=False)
    check("protobuf: profile add", rc == 0, f"rc={rc} {tail(out)}")
    rc, out = run(["profile", "protobuf", "proto-e2e", *proto_flags, "--topic", f"{RUN}proto-*",
                   "--value-proto-type", "shop.v1.Order", "--proto-skip-bytes", "2"], broker=False)
    check("protobuf: profile protobuf saves a topic rule", rc == 0, f"rc={rc} {tail(out)}")
    rc, out = run(["profile", "protobuf", "proto-e2e", "--topic", "x", "--value-proto-type", "Missing"],
                  broker=False)
    check("protobuf: profile protobuf refuses an unknown type", rc != 0 and "Missing" in out, f"rc={rc} {tail(out)}")
    rc, out = run(["-p", "proto-e2e", "-f", "json", "consume", st, "-b", "-n", "1", "-t", "8000", "-D"],
                  broker=False, timeout=40)
    recs = jsonl_lines(out)
    check("protobuf: consume -D uses the profile's rule and skip bytes",
          rc == 0 and len(recs) == 1 and recs[0].get("decoded") == expected, f"rc={rc} {tail(out, 600)}")
    rc, out = run(["-p", "proto-e2e", "-f", "json", "profile", "show", "proto-e2e"], broker=False)
    check("protobuf: profile show lists the rule", '"skip_bytes": 2' in out or '"skip_bytes":2' in out,
          tail(out, 400))

    # --- closed stdout/stderr pipes -------------------------------------
    po, wo = os.pipe()
    pe, we = os.pipe()
    pr = subprocess.Popen([F, "-b", BROKER, "consume", p, "-b", "-n", "3", "-t", "3000", "-g", f"{p}-pipe"],
                          stdout=wo, stderr=we, preexec_fn=LIMIT, env={**os.environ, **ISOLATED})
    for fd in (po, pe, wo, we):
        os.close(fd)
    try:
        rc = pr.wait(timeout=40)
    except subprocess.TimeoutExpired:
        pr.kill()
        rc = "timeout"
    check("closed stdout+stderr pipes: no crash", not crashed(rc), f"rc={rc}")

    # --- monitor export: /metrics without duplicate series --------------
    port = free_port()
    ex = subprocess.Popen([F, "-b", BROKER, "monitor", "export", "-P", str(port), "-i", "2"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, preexec_fn=LIMIT,
                          env={**os.environ, **ISOLATED})
    try:
        body, code = None, None
        for _ in range(40):
            time.sleep(0.5)
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as r:
                    code, body = r.status, r.read().decode(errors="replace")
                if "ferrika" in body or "kafka" in body:
                    break
            except (urllib.error.URLError, OSError):
                pass
        time.sleep(4)  # let a second scrape happen: series must not pile up
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as r:
            body = r.read().decode(errors="replace")
        series = [l.split(" ")[0] if "{" not in l else l.rsplit(" ", 1)[0] for l in body.splitlines() if l and not l.startswith("#")]
        dup = sorted({s for s in series if series.count(s) > 1})
        check("monitor export /metrics has samples and no duplicate series", code == 200 and series and not dup, f"code={code} dup={dup[:3]}")
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics?x=1", timeout=3) as r:
                q = r.status
        except urllib.error.HTTPError as e:
            q = e.code
        check("monitor export /metrics?x=1 answers 200", q == 200, f"status={q}")
    finally:
        ex.send_signal(signal.SIGTERM)
        try:
            ex.wait(timeout=10)
        except subprocess.TimeoutExpired:
            ex.kill()


def differing(out):
    """True when `diff --json` lists any record whose diff_type is not Identical."""
    return any(t != "Identical" for t in re.findall(r'"diff_type":\s*"(\w+)"', out))


def free_port():
    import socket
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def topic_names():
    rc, out = run(["-f", "json", "topics", "list"], timeout=30)
    try:
        return [t["name"] for t in json.loads(out)]
    except (ValueError, KeyError, TypeError):
        return re.findall(re.escape(ARGS.prefix) + r"[\w.\-]+", out)


def cleanup():
    rc, out = run(["monitor", "lag"], timeout=30)
    groups = sorted(set(re.findall(re.escape(RUN) + r"[\w.\-]+", out)))
    if groups:
        run(["offset", "delete-group", "-y", *groups], timeout=60)
    names = [n for n in topic_names() if n.startswith(RUN)]
    for name in names:
        run(["topics", "delete", name, "-y"])
    # Deletion finishes on the brokers after the request returns, so a list
    # taken at once may still show some topics: give them up to 10 s.
    for _ in range(10):
        left = [n for n in topic_names() if n.startswith(RUN)]
        if not left:
            break
        time.sleep(1)
    print(f"\ncleanup: deleted {len(names)} topics and {len(groups)} consumer groups, topics left: {left}")
    return not left


if not Path(F).exists():
    sys.exit(f"binary not found: {F} (build with `cargo build --release -p ferrika-cli`)")
print(f"ferrika smoke: binary={F} broker={BROKER} run={RUN}\n")
rc, out = run(["topics", "list"], timeout=30)
if rc != 0:
    sys.exit(f"cannot reach the broker at {BROKER}: {tail(out)}\nstart one: docker run -d --name ferrika-kafka-test -p 9092:9092 apache/kafka:3.9.0")
try:
    scenarios()
finally:
    clean = cleanup()
    shutil.rmtree(tmp, ignore_errors=True)
    srv.shutdown()
check("cleanup leaves no topics of this run", clean)
print(f"{sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
