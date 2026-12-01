"""Minimal Elasticsearch client for the serving layer (stdlib only, runs on the Spark driver)."""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
from typing import Any, Iterable, Mapping

log = logging.getLogger(__name__)

DATE = {"type": "date", "format": "epoch_millis||strict_date_optional_time"}
KEYWORD = {"type": "keyword"}

MAPPINGS: dict[str, dict[str, Any]] = {
    "alerts": {
        "alert_id": KEYWORD,
        "rule": KEYWORD,
        "entity": KEYWORD,
        "sources": KEYWORD,
        "window_start": DATE,
        "window_end": DATE,
        "first_event_ms": DATE,
        "last_event_ms": DATE,
        "detected_at": DATE,
        "latency_ms": {"type": "long"},
        "n_events": {"type": "integer"},
        "n_injected": {"type": "integer"},
        "is_true_positive": {"type": "boolean"},
        "amount_total": {"type": "double"},
        "max_amount": {"type": "double"},
        "threshold": {"type": "double"},
        "event_ids": KEYWORD,
        "incident_keys": KEYWORD,
        "fraud_patterns": KEYWORD,
    },
    "metrics": {
        "@timestamp": DATE,
        "batch_id": {"type": "long"},
        "batch_events": {"type": "long"},
        "batch_injected": {"type": "long"},
        "events": {"type": "long"},
        "injected": {"type": "long"},
        "events_per_sec": {"type": "double"},
        "alerts": {"type": "long"},
        "tp": {"type": "long"},
        "fp": {"type": "long"},
        "fn": {"type": "long"},
        "precision": {"type": "double"},
        "recall": {"type": "double"},
        "f1": {"type": "double"},
        "incidents": {"type": "long"},
        "detected": {"type": "long"},
        "alerts_by_rule": {"type": "object"},
    },
    "realtime_view": {
        "@timestamp": DATE,
        "batch_id": {"type": "long"},
        "source": KEYWORD,
        "events": {"type": "long"},
        "injected": {"type": "long"},
        "volume": {"type": "double"},
        "senders": {"type": "long"},
        "events_per_sec": {"type": "double"},
    },
    "batch_view": {
        "kind": KEYWORD,
        "run_at": DATE,
        "from_ms": DATE,
        "to_ms": DATE,
        "hour": DATE,
        "source": KEYWORD,
        "pattern": KEYWORD,
        "rule": KEYWORD,
        "target_pattern": KEYWORD,
        "events": {"type": "long"},
        "volume": {"type": "double"},
        "injected": {"type": "long"},
        "senders": {"type": "long"},
        "incidents": {"type": "long"},
        "detected": {"type": "long"},
        "detection_rate": {"type": "double"},
        "alerts": {"type": "long"},
        "alerts_per_hour": {"type": "double"},
        "tp": {"type": "long"},
        "fp": {"type": "long"},
        "fn": {"type": "long"},
        "precision": {"type": "double"},
        "recall": {"type": "double"},
        "f1": {"type": "double"},
        "best_model": KEYWORD,
        "auc_roc": {"type": "double"},
        "auc_pr": {"type": "double"},
        "rule_f1": {"type": "double"},
        "hybrid_recall": {"type": "double"},
    },
    "thresholds": {
        "asset": KEYWORD,
        "threshold": {"type": "double"},
        "quantile": {"type": "double"},
        "samples": {"type": "long"},
        "tp": {"type": "long"},
        "fp": {"type": "long"},
        "fn": {"type": "long"},
        "run_at": DATE,
    },
}


class ElasticError(RuntimeError):
    pass


class Elastic:
    def __init__(self, url: str, timeout: float = 30.0, retries: int = 5) -> None:
        self.url = url.rstrip("/")
        self.timeout = timeout
        self.retries = retries

    def _request(self, method: str, path: str, body: bytes | None = None, ndjson: bool = False) -> dict:
        headers = {"Content-Type": "application/x-ndjson" if ndjson else "application/json"}
        delay = 1.0
        for attempt in range(1, self.retries + 1):
            req = urllib.request.Request(f"{self.url}{path}", data=body, method=method, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return json.loads(resp.read() or b"{}")
            except urllib.error.HTTPError as exc:
                if exc.code < 500:
                    return {"_status": exc.code, **json.loads(exc.read() or b"{}")}
                err: Exception = exc
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                err = exc
            if attempt == self.retries:
                raise ElasticError(f"{method} {path} failed after {attempt} attempts: {err!r}")
            log.warning("%s %s failed (%r), retrying in %.0fs", method, path, err, delay)
            time.sleep(delay)
            delay = min(delay * 2, 30.0)
        raise AssertionError("unreachable")

    def ensure_indices(self, names: Iterable[str] = MAPPINGS) -> None:
        for name in names:
            body = {"mappings": {"properties": MAPPINGS[name]}, "settings": {"number_of_replicas": 0}}
            resp = self._request("PUT", f"/{name}", json.dumps(body).encode())
            status = resp.get("_status")
            if status and resp.get("error", {}).get("type") != "resource_already_exists_exception":
                raise ElasticError(f"create index {name}: {resp}")

    def bulk(self, index: str, docs: Iterable[Mapping[str, Any]], id_field: str | None = None,
             upsert_only: Iterable[str] = ()) -> int:
        """Index docs; with `upsert_only`, existing docs keep those fields from their first write."""
        keep = set(upsert_only)
        lines: list[str] = []
        for doc in docs:
            meta: dict[str, Any] = {"_index": index}
            if id_field:
                meta["_id"] = str(doc[id_field])
            if keep and id_field:
                partial = {k: v for k, v in doc.items() if k not in keep}
                lines += [json.dumps({"update": meta}), json.dumps({"doc": partial, "upsert": doc}, default=str)]
            else:
                lines += [json.dumps({"index": meta}), json.dumps(doc, default=str)]
        if not lines:
            return 0
        resp = self._request("POST", "/_bulk", ("\n".join(lines) + "\n").encode(), ndjson=True)
        if resp.get("_status"):
            raise ElasticError(f"bulk {index}: {resp}")
        if resp.get("errors"):
            failed = [item for item in resp["items"] for r in item.values() if r.get("error")]
            raise ElasticError(f"bulk {index}: {len(failed)} failed, first: {failed[0]}")
        return len(lines) // 2

    def search(self, index: str, body: Mapping[str, Any]) -> dict:
        resp = self._request("POST", f"/{index}/_search", json.dumps(body).encode())
        if resp.get("_status") == 404:
            return {"hits": {"total": {"value": 0}, "hits": []}, "aggregations": {}}
        if resp.get("_status"):
            raise ElasticError(f"search {index}: {resp}")
        return resp

    def count(self, index: str) -> int:
        resp = self._request("GET", f"/{index}/_count")
        if resp.get("_status") == 404:
            return 0
        if resp.get("_status"):
            raise ElasticError(f"count {index}: {resp}")
        return int(resp.get("count", 0))

    def search_all(self, index: str, size: int = 10_000) -> list[dict]:
        resp = self.search(index, {"size": size})
        return [hit["_source"] for hit in resp["hits"]["hits"]]
