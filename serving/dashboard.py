"""Serving dashboard API & static UI server (stdlib only).

Queries Elasticsearch (`metrics`, `realtime_view`, `alerts`, `batch_view`, `thresholds`)
and serves the minimal monitoring UI under `serving/static/`. Falls back to the recorded
run snapshot (`serving/snapshot.json`) when Elasticsearch is unreachable and
`--allow-snapshot` is enabled, labeling the response mode clearly as `snapshot`.

    uv run python -m serving.dashboard --port 3000
"""

from __future__ import annotations

import argparse
import json
import logging
import mimetypes
import os
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from serving.es import MAPPINGS, Elastic, ElasticError

STATIC_DIR = Path(__file__).resolve().parent / "static"
SNAPSHOT_PATH = Path(__file__).resolve().parent / "snapshot.json"

WINDOWS_MS = {
    "15m": 15 * 60 * 1000,
    "1h": 60 * 60 * 1000,
    "24h": 24 * 60 * 60 * 1000,
}
VALID_RULES = ("all", "amount", "burst", "smurfing", "relay", "ml")

log = logging.getLogger("dashboard")


def load_snapshot() -> dict[str, Any]:
    return json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))


def query_overview(
    es: Elastic,
    window: str = "1h",
    rule: str = "all",
    now_ms: int | None = None,
) -> dict[str, Any]:
    """Assemble the dashboard payload from Elasticsearch serving indices."""
    window = window if window in WINDOWS_MS else "1h"
    rule = rule if rule in VALID_RULES else "all"
    now = now_ms if now_ms is not None else int(time.time() * 1000)
    since = now - WINDOWS_MS[window]

    metrics_resp = es.search(
        "metrics",
        {
            "size": 120,
            "query": {"range": {"@timestamp": {"gte": since}}},
            "sort": [{"@timestamp": "asc"}],
        },
    )
    metric_docs = [h["_source"] for h in metrics_resp["hits"]["hits"]]
    if not metric_docs:
        latest_resp = es.search("metrics", {"size": 60, "sort": [{"@timestamp": "desc"}]})
        metric_docs = list(reversed([h["_source"] for h in latest_resp["hits"]["hits"]]))

    latest_metric = metric_docs[-1] if metric_docs else {}
    series = [
        {
            "ts": m.get("@timestamp"),
            "tps": round(m["events_per_sec"], 2) if m.get("events_per_sec") is not None else 0.0,
            "precision": m.get("precision"),
            "recall": m.get("recall"),
            "f1": m.get("f1"),
            "batch_events": m.get("batch_events", 0),
        }
        for m in metric_docs[-40:]
    ]

    alert_filter: list[dict[str, Any]] = []
    if rule != "all":
        alert_filter.append({"term": {"rule": rule}})
    alert_query: dict[str, Any] = {"bool": {"filter": alert_filter}} if alert_filter else {"match_all": {}}

    alerts_resp = es.search(
        "alerts",
        {
            "size": 25,
            "query": alert_query,
            "sort": [{"detected_at": "desc"}],
            "aggs": {
                "by_rule": {
                    "terms": {"field": "rule", "size": 10},
                    "aggs": {
                        "tp": {"filter": {"term": {"is_true_positive": True}}},
                        "p50": {"percentiles": {"field": "latency_ms", "percents": [50]}},
                    },
                },
                "top_entities": {
                    "terms": {"field": "entity", "size": 8},
                    "aggs": {
                        "rules": {"terms": {"field": "rule", "size": 5}},
                        "max_amount": {"max": {"field": "max_amount"}},
                        "tp": {"filter": {"term": {"is_true_positive": True}}},
                    },
                },
                "p50_latency": {"percentiles": {"field": "latency_ms", "percents": [50]}},
            },
        },
    )
    alerts = [h["_source"] for h in alerts_resp["hits"]["hits"]]
    aggs = alerts_resp.get("aggregations", {})

    # Latest historical rule evaluation from batch_view
    batch_resp = es.search(
        "batch_view",
        {
            "size": 10,
            "query": {"term": {"kind": "rule_eval"}},
            "sort": [{"run_at": "desc"}],
        },
    )
    batch_by_rule: dict[str, dict[str, Any]] = {}
    for hit in batch_resp["hits"]["hits"]:
        doc = hit["_source"]
        batch_by_rule.setdefault(doc.get("rule", ""), doc)

    rules = []
    for b in aggs.get("by_rule", {}).get("buckets", []):
        total = b["doc_count"]
        tp = b.get("tp", {}).get("doc_count", 0)
        p50 = b.get("p50", {}).get("values", {}).get("50.0")
        b_eval = batch_by_rule.get(b["key"], {})
        rules.append(
            {
                "rule": b["key"],
                "alerts": total,
                "tp": tp,
                "fp": total - tp,
                "precision": (tp / total) if total else None,
                "p50_ms": round(p50) if p50 is not None else None,
                "batch_precision": b_eval.get("precision"),
                "batch_recall": b_eval.get("recall"),
            }
        )

    top_entities = []
    for b in aggs.get("top_entities", {}).get("buckets", []):
        top_entities.append(
            {
                "entity": b["key"],
                "alerts": b["doc_count"],
                "rules": [r["key"] for r in b.get("rules", {}).get("buckets", [])],
                "max_amount": b.get("max_amount", {}).get("value"),
                "tp_count": b.get("tp", {}).get("doc_count", 0),
            }
        )

    rt_resp = es.search(
        "realtime_view",
        {
            "size": 0,
            "query": {"range": {"@timestamp": {"gte": since}}},
            "aggs": {
                "by_source": {
                    "terms": {"field": "source", "size": 10},
                    "aggs": {
                        "events": {"sum": {"field": "events"}},
                        "volume": {"sum": {"field": "volume"}},
                    },
                }
            },
        },
    )
    sources = [
        {
            "source": b["key"],
            "events": int(b.get("events", {}).get("value", 0)),
            "volume": float(b.get("volume", {}).get("value", 0.0)),
        }
        for b in rt_resp.get("aggregations", {}).get("by_source", {}).get("buckets", [])
    ]

    thresholds = sorted(
        es.search_all("thresholds", size=50),
        key=lambda d: -int(d.get("samples", 0)),
    )[:10]

    p50_all = aggs.get("p50_latency", {}).get("values", {}).get("50.0")
    batch_all = batch_by_rule.get("all", {})

    return {
        "mode": "live",
        "updated_at": now,
        "window": window,
        "rule": rule,
        "kpis": {
            "tps": round(latest_metric["events_per_sec"], 1) if latest_metric.get("events_per_sec") is not None else 0.0,
            "events": int(latest_metric.get("events", 0)),
            "injected": int(latest_metric.get("injected", 0)),
            "alerts": int(latest_metric.get("alerts", len(alerts))),
            "tp": int(latest_metric.get("tp", 0)),
            "fp": int(latest_metric.get("fp", 0)),
            "fn": int(latest_metric.get("fn", 0)),
            "precision": latest_metric.get("precision"),
            "recall": latest_metric.get("recall"),
            "f1": latest_metric.get("f1"),
            "p50_latency_ms": round(p50_all) if p50_all is not None else None,
            "batch_f1": batch_all.get("f1"),
        },
        "series": series,
        "sources": sources,
        "rules": rules,
        "top_entities": top_entities,
        "alerts": alerts,
        "thresholds": thresholds,
    }


def filter_snapshot(snap: dict[str, Any], window: str, rule: str) -> dict[str, Any]:
    out = json.loads(json.dumps(snap))
    out["updated_at"] = int(time.time() * 1000)
    out["window"] = window if window in WINDOWS_MS else "1h"
    out["rule"] = rule if rule in VALID_RULES else "all"
    if out["rule"] != "all":
        out["alerts"] = [a for a in out["alerts"] if a.get("rule") == out["rule"]]
        out["top_entities"] = [e for e in out["top_entities"] if out["rule"] in e.get("rules", [])]
    return out


def make_handler(es: Elastic, allow_snapshot: bool = True, static_dir: Path = STATIC_DIR):
    snapshot_cache = load_snapshot() if allow_snapshot and SNAPSHOT_PATH.exists() else None

    class DashboardHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            log.debug("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_file(self, path: Path) -> None:
            try:
                resolved = path.resolve()
                resolved.relative_to(static_dir.resolve())
            except ValueError:
                self.send_error(HTTPStatus.FORBIDDEN)
                return
            if not resolved.is_file():
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            content_type, _ = mimetypes.guess_type(str(resolved))
            body = resolved.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{content_type or 'application/octet-stream'}; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)

            if parsed.path == "/api/health":
                try:
                    counts = {idx: es.count(idx) for idx in MAPPINGS}
                    self._send_json({"ok": True, "mode": "live", "indices": counts})
                except ElasticError as exc:
                    if snapshot_cache is not None:
                        self._send_json({"ok": True, "mode": "snapshot", "error": str(exc)})
                    else:
                        self._send_json({"ok": False, "error": str(exc)}, status=HTTPStatus.SERVICE_UNAVAILABLE)
                return

            if parsed.path == "/api/overview":
                window = (qs.get("window") or ["1h"])[0]
                rule = (qs.get("rule") or ["all"])[0]
                try:
                    data = query_overview(es, window=window, rule=rule)
                    if data["kpis"]["events"] == 0 and not data["alerts"] and snapshot_cache is not None:
                        data = filter_snapshot(snapshot_cache, window, rule)
                    self._send_json(data)
                except ElasticError as exc:
                    if snapshot_cache is not None:
                        self._send_json(filter_snapshot(snapshot_cache, window, rule))
                    else:
                        self._send_json({"error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
                return

            rel = "index.html" if parsed.path in ("/", "") else parsed.path.lstrip("/")
            self._send_file(static_dir / rel)

    return DashboardHandler


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m serving.dashboard")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=int(os.environ.get("DASHBOARD_PORT", "3000")))
    p.add_argument("--es", default=os.environ.get("ES_URL", "http://localhost:9200"))
    p.add_argument("--no-snapshot", action="store_true", help="disable fallback to recorded snapshot")
    return p.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    es = Elastic(args.es, timeout=3.0, retries=1)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(es, allow_snapshot=not args.no_snapshot))
    log.info("serving dashboard at http://%s:%d (ES=%s)", args.host, args.port, args.es)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
