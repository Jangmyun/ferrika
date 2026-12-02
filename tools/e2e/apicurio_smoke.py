#!/usr/bin/env python3
"""Apicurio Registry 3.x and Kafka smoke test. Use throw-away services only."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.request
import uuid

binary = sys.argv[1] if len(sys.argv) > 1 else 'target/debug/ferrika'
registry = os.environ.get('APICURIO_URL', 'http://localhost:18080')
broker = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
topic = 'zz-apicurio-' + uuid.uuid4().hex[:8]
schema = '{"type":"record","name":"Example","fields":[{"name":"n","type":"int"}]}'

with tempfile.TemporaryDirectory(prefix='ferrika-apicurio-') as tmp:
    env = dict(os.environ, FERRIKA_CONFIG_DIR=tmp, FERRIKA_SECRET_STORE='file')
    def run(*args):
        p = subprocess.run([binary, *args], env=env, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=60)
        if p.returncode:
            raise RuntimeError(f'{args}: {p.stdout} {p.stderr}')
        return p.stdout
    try:
        run('profile', 'add', 'apicurio', '-b', broker, '--schema-registry', registry + '/apis/ccompat/v7', '--schema-registry-flavor', 'apicurio')
        body = json.dumps({'schema': schema}).encode()
        req = urllib.request.Request(registry + '/apis/ccompat/v7/subjects/' + topic + '-value/versions', body, {'Content-Type': 'application/vnd.schemaregistry.v1+json'})
        with urllib.request.urlopen(req) as response:
            content_id = json.load(response)['id']
        with urllib.request.urlopen(registry + '/apis/registry/v3/search/versions?contentId=' + str(content_id)) as response:
            global_id = json.load(response)['versions'][0]['globalId']
        run('-p', 'apicurio', 'topics', 'create', topic)
        raw = Path(tmp) / 'records.jsonl'
        records = [
            {'topic': topic, 'partition': 0, 'offset': 0, 'payload_base64': base64.b64encode(bytes([84])).decode(), 'header_list': [{'key': 'apicurio.value.globalId', 'value_base64': base64.b64encode(global_id.to_bytes(8, 'big')).decode()}]},
            {'topic': topic, 'partition': 0, 'offset': 1, 'payload_base64': base64.b64encode(bytes([0]) + content_id.to_bytes(4, 'big') + bytes([84])).decode()},
            # Legacy eight-byte global id after the magic byte.
            {'topic': topic, 'partition': 0, 'offset': 2, 'payload_base64': base64.b64encode(bytes([0]) + global_id.to_bytes(8, 'big') + bytes([84])).decode()},
            {'topic': topic, 'partition': 0, 'offset': 3, 'payload_base64': base64.b64encode(bytes([84])).decode(), 'header_list': [{'key': 'apicurio.value.contentId', 'value_base64': base64.b64encode(content_id.to_bytes(8, 'big')).decode()}]},
        ]
        raw.write_text(''.join(json.dumps(r) + '\n' for r in records), encoding='utf-8')
        run('-p', 'apicurio', 'restore', topic, '-i', str(raw))
        output = run('-p', 'apicurio', '-f', 'json', 'consume', topic, '-b', '-n', '4', '-t', '15000', '-D')
        rows = []
        for line in output.splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                pass
        assert sum(row.get('decoded') == {'n': 42} for row in rows if isinstance(row, dict)) == 4, output
        print('PASS Apicurio native header and eight-byte and ccompat decode (4 records)')
    finally:
        subprocess.run([binary, '-p', 'apicurio', 'topics', 'delete', topic, '--yes'], env=env, capture_output=True, timeout=60)
        req = urllib.request.Request(registry + '/apis/ccompat/v7/subjects/' + topic + '-value', method='DELETE')
        try:
            urllib.request.urlopen(req).close()
        except OSError:
            pass
