import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer

import pytest

from serving.dashboard import filter_snapshot, load_snapshot, make_handler, query_overview
from serving.es import MAPPINGS, Elastic


class MockES(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _reply(self, body, code=200):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.endswith("/_count"):
            return self._reply({"count": 7})
        self._reply({}, 404)

    def do_POST(self):
        index = self.path.split("/")[1]
        if index == "metrics":
            return self._reply(
                {
                    "hits": {
                        "hits": [
                            {
                                "_source": {
                                    "@timestamp": 1_794_535_560_000,
                                    "batch_events": 1200,
                                    "events": 12000,
                                    "injected": 240,
                                    "events_per_sec": 120.5,
                                    "alerts": 42,
                                    "tp": 39,
                                    "fp": 3,
                                    "fn": 2,
                                    "precision": 0.928,
                                    "recall": 0.951,
                                    "f1": 0.939,
                                }
                            }
                        ]
                    }
                }
            )
        if index == "alerts":
            return self._reply(
                {
                    "hits": {
                        "hits": [
                            {
                                "_source": {
                                    "alert_id": "a1",
                                    "rule": "burst",
                                    "entity": "bc1qtest",
                                    "sources": ["injector"],
                                    "n_events": 20,
                                    "amount_total": 4.2,
                                    "max_amount": 0.4,
                                    "latency_ms": 6200,
                                    "detected_at": 1_794_535_560_000,
                                    "is_true_positive": True,
                                }
                            }
                        ]
                    },
                    "aggregations": {
                        "by_rule": {
                            "buckets": [
                                {
                                    "key": "burst",
                                    "doc_count": 10,
                                    "tp": {"doc_count": 10},
                                    "p50": {"values": {"50.0": 6200.0}},
                                }
                            ]
                        },
                        "top_entities": {
                            "buckets": [
                                {
                                    "key": "bc1qtest",
                                    "doc_count": 5,
                                    "rules": {"buckets": [{"key": "burst"}]},
                                    "max_amount": {"value": 0.4},
                                    "tp": {"doc_count": 5},
                                }
                            ]
                        },
                        "p50_latency": {"values": {"50.0": 6200.0}},
                    },
                }
            )
        if index == "batch_view":
            return self._reply(
                {
                    "hits": {
                        "hits": [
                            {"_source": {"kind": "rule_eval", "rule": "burst", "precision": 1.0, "recall": 1.0, "f1": 1.0}},
                            {"_source": {"kind": "rule_eval", "rule": "all", "precision": 0.98, "recall": 0.94, "f1": 0.96}},
                        ]
                    }
                }
            )
        if index == "realtime_view":
            return self._reply(
                {
                    "hits": {"hits": []},
                    "aggregations": {
                        "by_source": {
                            "buckets": [{"key": "binance", "events": {"value": 11500}, "volume": {"value": 250000.0}}]
                        }
                    },
                }
            )
        if index == "thresholds":
            return self._reply({"hits": {"hits": [{"_source": {"asset": "BTC", "threshold": 50.15, "samples": 6000}}]}})
        self._reply({"hits": {"hits": []}})


@pytest.fixture
def mock_es():
    srv = HTTPServer(("127.0.0.1", 0), MockES)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield Elastic(f"http://127.0.0.1:{srv.server_port}", retries=1)
    srv.shutdown()


def test_realtime_view_mapping_is_registered():
    assert {"realtime_view", "batch_view", "alerts", "metrics", "thresholds"} <= set(MAPPINGS)
    assert MAPPINGS["realtime_view"]["@timestamp"]["type"] == "date"


def test_query_overview_assembles_live_es_indices(mock_es):
    data = query_overview(mock_es, window="1h", rule="all", now_ms=1_794_535_600_000)
    assert data["mode"] == "live"
    assert data["kpis"]["tps"] == 120.5
    assert data["kpis"]["events"] == 12000
    assert data["kpis"]["p50_latency_ms"] == 6200
    assert data["kpis"]["batch_f1"] == 0.96
    assert data["rules"][0]["rule"] == "burst"
    assert data["rules"][0]["precision"] == 1.0
    assert data["top_entities"][0]["entity"] == "bc1qtest"
    assert data["sources"] == [{"source": "binance", "events": 11500, "volume": 250000.0}]
    assert data["thresholds"][0]["asset"] == "BTC"


def test_dashboard_http_serves_ui_and_snapshot_fallback():
    dead_es = Elastic("http://127.0.0.1:9", timeout=0.3, retries=1)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(dead_es, allow_snapshot=True))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_port}"
    try:
        html = urllib.request.urlopen(f"{base}/").read().decode()
        assert "<title>PigData" in html

        overview = json.loads(urllib.request.urlopen(f"{base}/api/overview?window=1h&rule=burst").read())
        assert overview["mode"] == "snapshot"
        assert overview["alerts"] and all(a["rule"] == "burst" for a in overview["alerts"])

        health = json.loads(urllib.request.urlopen(f"{base}/api/health").read())
        assert health["ok"] is True and health["mode"] == "snapshot"
    finally:
        srv.shutdown()


def test_filter_snapshot_respects_rule_filter():
    snap = load_snapshot()
    only_relay = filter_snapshot(snap, "15m", "relay")
    assert only_relay["window"] == "15m"
    assert all(a["rule"] == "relay" for a in only_relay["alerts"])
    assert all("relay" in e["rules"] for e in only_relay["top_entities"])
