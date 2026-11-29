#!/usr/bin/env python3
"""End-to-end check of `ferrika schema infer` against a real Kafka broker
and a fake Schema Registry.

Produces JSON records into a fresh topic, infers JSON Schema, Avro and
Protobuf schemas from them, and registers through `--register` against an
in-process registry that keeps subjects in memory (register, versions,
compatibility answers set by the test).

Start a throw-away broker first (KRaft, single node, no auth):

    docker run -d --name ferrika-kafka-test -p 9092:9092 apache/kafka:3.9.0

Run (needs only the Python 3 standard library):

    cargo build --release -p ferrika-cli
    python3 tools/e2e/schema_infer_smoke.py                  # target/release/ferrika
    python3 tools/e2e/schema_infer_smoke.py path/to/ferrika --broker host:9092

Every topic is named <prefix><run id>-... and deleted at the end. Every
command runs with a throw-away config directory and the file secret store.
Exit code 0 when every check passes, 1 when any fails.
"""
import argparse
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
parser.add_argument("binary", nargs="?", default=str(ROOT / "target" / "release" / "ferrika"))
parser.add_argument("--broker", default="localhost:9092")
parser.add_argument("--prefix", default="zz-")
ARGS = parser.parse_args()

RUN = f"{ARGS.prefix}{uuid.uuid4().hex[:6]}-"
TMP = Path(tempfile.mkdtemp(prefix="ferrika-infer-"))
HOME = TMP / "home"
HOME.mkdir()
ISOLATED = {
    "HOME": str(HOME),
    "USERPROFILE": str(HOME),
    "FERRIKA_CONFIG_DIR": str(HOME / ".ferrika"),
    "FERRIKA_SECRET_STORE": "file",
}
results = []
created = []


def run(args, stdin=None, timeout=60):
    env = dict(os.environ)
    env.update(ISOLATED)
    p = subprocess.run([ARGS.binary, "-b", ARGS.broker] + args, capture_output=True, text=True,
                       encoding="utf-8", errors="replace", input=stdin if stdin is not None else "",
                       timeout=timeout, env=env)
    return p.returncode, p.stdout, p.stderr


def check(name, ok, detail=""):
    results.append(bool(ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail[-400:]}]" if detail and not ok else ""), flush=True)


def topic(name, records, partitions=1):
    t = f"{RUN}{name}"
    run(["topics", "create", t, "-p", str(partitions)])
    created.append(t)
    rc, out, err = run(["produce", t, "-s", "|"], stdin="\n".join(records) + "\n")
    if rc != 0:
        print(f"produce into {t} failed: {err}", file=sys.stderr)
    return t


# --- fake Schema Registry ------------------------------------------------
class State:
    subjects = {}          # subject -> list of schema texts
    compatible = True      # answer of the compatibility endpoints
    requests = []          # (method, path, body)
    lock = threading.Lock()


class Registry(http.server.BaseHTTPRequestHandler):
    def reply(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def parts(self):
        return [p for p in self.path.split("?")[0].split("/") if p]

    def do_GET(self):
        p = self.parts()
        with State.lock:
            State.requests.append(("GET", self.path, None))
            if p[:1] == ["config"]:
                return self.reply(200, {"compatibilityLevel": "BACKWARD"})
            if len(p) >= 3 and p[0] == "subjects" and p[2] == "versions":
                versions = State.subjects.get(p[1])
                if not versions:
                    return self.reply(404, {"error_code": 40401, "message": f"Subject '{p[1]}' not found."})
                if len(p) == 3:
                    return self.reply(200, list(range(1, len(versions) + 1)))
                n = len(versions) if p[3] == "latest" else int(p[3])
                schema, schema_type = versions[n - 1]
                body = {"subject": p[1], "version": n, "id": 100 + n, "schema": schema}
                if schema_type:
                    body["schemaType"] = schema_type
                return self.reply(200, body)
            return self.reply(404, {"error_code": 40400, "message": "not found"})

    def do_POST(self):
        p = self.parts()
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        with State.lock:
            State.requests.append(("POST", self.path, body))
            if p[:1] == ["compatibility"]:
                return self.reply(200, {"is_compatible": State.compatible})
            if len(p) == 3 and p[0] == "subjects" and p[2] == "versions":
                State.subjects.setdefault(p[1], []).append((body["schema"], body.get("schemaType")))
                return self.reply(200, {"id": 100 + len(State.subjects[p[1]])})
            return self.reply(404, {"error_code": 40400, "message": "not found"})

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Registry)
threading.Thread(target=srv.serve_forever, daemon=True).start()
REG = f"http://127.0.0.1:{srv.server_address[1]}"


def registrations(subject):
    return [r for r in State.requests if r[0] == "POST" and r[1] == f"/subjects/{subject}/versions"]


def scenarios():
    orders = [
        json.dumps({"id": i, "amount": i * 1.5, "status": ["NEW", "PAID"][i % 2],
                    "at": f"2024-05-0{1 + i % 9}T10:00:00Z", "email": f"user{i}@example.com",
                    "items": [{"sku": f"s{i}", "qty": i}], "note": None if i % 3 else "gift",
                    **({"coupon": "X"} if i % 2 else {})})
        for i in range(12)
    ]
    keyed = [f'{{"order":{i}}}|' + r for i, r in enumerate(orders)]
    t = topic("orders", keyed, partitions=3)

    # JSON Schema to stdout.
    rc, out, err = run(["schema", "infer", t])
    try:
        schema = json.loads(out)
    except ValueError:
        schema = {}
    props = schema.get("properties", {})
    check("json-schema: draft 2020-12 document", rc == 0 and schema.get("$schema", "").endswith("2020-12/schema"), err)
    check("json-schema: required = fields in every record",
          schema.get("required") == ["amount", "at", "email", "id", "items", "note", "status"], out)
    check("json-schema: types, formats, nullable",
          props.get("id") == {"type": "integer"} and props.get("at", {}).get("format") == "date-time"
          and props.get("email", {}).get("format") == "email"
          and props.get("note", {}).get("type") == ["string", "null"], out)
    check("json-schema: no enum values unless asked", "enum" not in out, out)
    check("json-schema: report on stderr names optional fields", "$.coupon" in err, err)

    # Enums when asked; the email values never become enum values.
    rc, out, err = run(["schema", "infer", t, "--enums"])
    check("--enums: status becomes an enum", rc == 0 and '"NEW"' in out and '"PAID"' in out, out + err)
    check("--enums: no PII values", "example.com" not in out.replace("json-schema.org", ""), out)

    # Avro to a file, lenient required ratio.
    avsc = TMP / "orders.avsc"
    rc, out, err = run(["schema", "infer", t, "--format", "avro", "--required-ratio", "0.5",
                        "--namespace", "com.acme", "-o", str(avsc)])
    try:
        avro = json.loads(avsc.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        avro = {}
    fields = {f["name"]: f for f in avro.get("fields", [])}
    check("avro: record named after the topic, in the namespace",
          rc == 0 and avro.get("type") == "record" and avro.get("namespace") == "com.acme", err)
    check("avro: optional field is a null union with default null",
          fields.get("note", {}).get("type") == ["null", "string"] and "default" in fields.get("note", {}), json.dumps(avro))
    check("avro: coupon (50%) required at --required-ratio 0.5", fields.get("coupon", {}).get("type") == "string", json.dumps(avro))
    check("avro: long and double", fields.get("id", {}).get("type") == "long" and fields.get("amount", {}).get("type") == "double", json.dumps(avro))
    check("avro: -o leaves stdout empty", out.strip() == "", out)

    # Protobuf.
    rc, out, err = run(["schema", "infer", t, "--format", "protobuf", "--logical-types"])
    check("protobuf: proto3 message with nested items",
          rc == 0 and 'syntax = "proto3";' in out and "repeated ItemsItem items" in out
          and "google.protobuf.Timestamp at" in out, out + err)

    # Keys, JSON output.
    rc, out, err = run(["-f", "json", "schema", "infer", t, "--key"])
    try:
        doc = json.loads(out)
    except ValueError:
        doc = {}
    check("--key -f json: one document with the keys' schema and the report",
          rc == 0 and doc.get("key") is True and '"order"' in doc.get("schema", "")
          and doc.get("sample", {}).get("used") == 12 and doc.get("report", {}).get("samples") == 12, out + err)

    # -n limits the sample; --from-beginning reads the oldest.
    rc, out, err = run(["-f", "json", "schema", "infer", t, "-n", "4", "--from-beginning"])
    try:
        used = json.loads(out)["sample"]["read"]
    except (ValueError, KeyError):
        used = None
    check("-n 4 --from-beginning reads 4 records", rc == 0 and used == 4, out + err)

    # A time after every record: nothing to infer from.
    rc, out, err = run(["schema", "infer", t, "--from-timestamp", "4102444800000"])
    check("--from-timestamp past the end fails clearly", rc != 0 and "No JSON values" in err, err)

    # Conflicting types.
    c = topic("conflict", ['{"v":1}', '{"v":"one"}', '{"v":2}'])
    rc, out, err = run(["schema", "infer", c])
    check("conflict: union and a warning", rc == 0 and '"integer"' in out and '"string"' in out and "$.v" in err, out + err)
    rc, out, err = run(["schema", "infer", c, "--fail-on-conflict"])
    check("--fail-on-conflict exits non-zero", rc != 0 and "different types" in err, err)

    # Values that are not JSON.
    n = topic("text", ["plain text", "more text"])
    rc, out, err = run(["schema", "infer", n])
    check("non-JSON values: an error, no schema", rc != 0 and out.strip() == "" and "No JSON values" in err, out + err)

    # --register: dry run on a new subject registers nothing.
    subject = f"{t}-value"
    rc, out, err = run(["schema", "infer", t, "--format", "avro", "-S", REG, "--register", subject, "--dry-run"])
    check("--register --dry-run: new subject, nothing registered",
          rc == 0 and "Dry run" in err and not registrations(subject), err)

    # Without --yes and no answer on stdin: aborted.
    rc, out, err = run(["schema", "infer", t, "--format", "avro", "-S", REG, "--register", subject])
    check("--register without --yes asks and aborts on no answer", rc != 0 and not registrations(subject), err)

    # --yes registers through the register path.
    rc, out, err = run(["schema", "infer", t, "--format", "avro", "-S", REG, "--register", subject, "--yes"])
    regs = registrations(subject)
    check("--register --yes registers the inferred Avro schema",
          rc == 0 and len(regs) == 1 and json.loads(regs[0][2]["schema"]).get("type") == "record"
          and "schemaType" not in regs[0][2], err)

    # The subject now exists: an incompatible schema is refused.
    State.compatible = False
    rc, out, err = run(["schema", "infer", t, "--format", "avro", "-S", REG, "--register", subject, "--yes"])
    check("--register refuses an incompatible schema", rc != 0 and "not compatible" in err and len(registrations(subject)) == 1, err)
    check("compatibility was asked before registering",
          any(r[0] == "POST" and r[1].startswith(f"/compatibility/subjects/{subject}") for r in State.requests))

    # Compatible: a second version, as JSON Schema with its type.
    State.compatible = True
    json_subject = f"{t}-json"
    rc, out, err = run(["-f", "json", "schema", "infer", t, "-S", REG, "--register", json_subject, "--yes"])
    regs = registrations(json_subject)
    try:
        doc = json.loads(out)
    except ValueError:
        doc = {}
    check("--register JSON Schema sends schemaType JSON and reports the id",
          rc == 0 and len(regs) == 1 and regs[0][2].get("schemaType") == "JSON"
          and doc.get("registered", {}).get("id") == 101 and doc["registered"]["check"] == "new", out + err)


try:
    scenarios()
finally:
    for t in created:
        run(["topics", "delete", t, "-y"])
    srv.shutdown()

failed = results.count(False)
print(f"\n{len(results) - failed}/{len(results)} checks passed")
sys.exit(1 if failed else 0)
