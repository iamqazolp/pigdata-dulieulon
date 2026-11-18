import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from serving.es import MAPPINGS, Elastic, ElasticError


class FakeElastic(BaseHTTPRequestHandler):
    indices: dict = {}
    requests: list = []

    def log_message(self, *args):
        pass

    def reply(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()

    def do_PUT(self):
        name = self.path.strip("/")
        body = json.loads(self.body())
        self.requests.append(("PUT", name, body))
        if name in self.indices:
            return self.reply(400, {"error": {"type": "resource_already_exists_exception"}})
        self.indices[name] = {}
        self.reply(200, {"acknowledged": True})

    def do_POST(self):
        if self.path == "/_bulk":
            lines = [json.loads(line) for line in self.body().splitlines() if line]
            items = []
            for action, doc in zip(lines[::2], lines[1::2]):
                (op, meta), = action.items()
                index = self.indices.setdefault(meta["_index"], {})
                doc_id = meta.get("_id", str(len(index)))
                if op == "update":
                    index[doc_id] = {**index[doc_id], **doc["doc"]} if doc_id in index else doc["upsert"]
                else:
                    index[doc_id] = doc
                items.append({op: {"status": 200}})
            return self.reply(200, {"errors": False, "items": items})
        name = self.path.split("/")[1]
        if name not in self.indices:
            return self.reply(404, {"error": {"type": "index_not_found_exception"}})
        hits = [{"_source": d} for d in self.indices[name].values()]
        self.reply(200, {"hits": {"hits": hits}})


@pytest.fixture
def es():
    FakeElastic.indices = {}
    FakeElastic.requests = []
    server = HTTPServer(("127.0.0.1", 0), FakeElastic)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield Elastic(f"http://127.0.0.1:{server.server_port}", retries=1)
    server.shutdown()


def test_ensure_indices_creates_mappings_and_is_idempotent(es):
    es.ensure_indices()
    es.ensure_indices()
    created = [(name, body) for _, name, body in FakeElastic.requests]
    assert sorted({n for n, _ in created}) == sorted(MAPPINGS)
    alerts = next(body for name, body in created if name == "alerts")
    assert alerts["mappings"]["properties"]["detected_at"]["type"] == "date"


def test_bulk_indexes_by_id_and_overwrites(es):
    assert es.bulk("thresholds", [{"asset": "BTC", "threshold": 20.0}], id_field="asset") == 1
    es.bulk("thresholds", [{"asset": "BTC", "threshold": 25.0}], id_field="asset")
    assert es.search_all("thresholds") == [{"asset": "BTC", "threshold": 25.0}]


def test_bulk_upsert_keeps_first_detection_time(es):
    first = {"alert_id": "a1", "n_events": 15, "detected_at": 1000}
    later = {"alert_id": "a1", "n_events": 20, "detected_at": 9000}
    es.bulk("alerts", [first], id_field="alert_id", upsert_only=("detected_at",))
    es.bulk("alerts", [later], id_field="alert_id", upsert_only=("detected_at",))
    assert es.search_all("alerts") == [{"alert_id": "a1", "n_events": 20, "detected_at": 1000}]


def test_bulk_skips_empty_batches_and_search_tolerates_missing_index(es):
    assert es.bulk("alerts", []) == 0
    assert es.search_all("thresholds") == []


def test_unreachable_cluster_raises_after_retries():
    with pytest.raises(ElasticError):
        Elastic("http://127.0.0.1:9", timeout=0.5, retries=1).search_all("alerts")
