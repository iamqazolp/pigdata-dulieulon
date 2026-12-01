"""Health check of the storage, batch and speed layers from the host.

    uv run python scripts/check_layers.py
"""

import argparse
import json
import sys
import urllib.error
import urllib.request


def get(url: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return {"_status": exc.code}


def fmt(x) -> str:
    return "-" if x is None else f"{x:.3f}" if isinstance(x, float) else str(x)


def check_hdfs(webhdfs: str) -> bool:
    days = get(f"{webhdfs}/webhdfs/v1/pigdata/events?op=LISTSTATUS")
    if "_status" in days:
        print("HDFS   no /pigdata/events yet")
        return False
    parts = [s["pathSuffix"] for s in days["FileStatuses"]["FileStatus"] if s["pathSuffix"].startswith("date=")]
    if not parts:
        print("HDFS   /pigdata/events has no date partitions")
        return False
    last = sorted(parts)[-1]
    hours = get(f"{webhdfs}/webhdfs/v1/pigdata/events/{last}?op=LISTSTATUS")["FileStatuses"]["FileStatus"]
    print(f"HDFS   {len(parts)} day partition(s), latest {last} with {len(hours)} hour partition(s)")
    return True


def check_es(es: str) -> bool:
    ok = True
    for index in ("realtime_view", "alerts", "metrics", "batch_view", "thresholds"):
        count = get(f"{es}/{index}/_count").get("count")
        print(f"ES     {index:<13} {fmt(count)} docs")
        ok &= index in ("batch_view", "thresholds") or bool(count)
    latest = get(f"{es}/metrics/_search", {"size": 1, "sort": [{"@timestamp": "desc"}]})
    hits = latest.get("hits", {}).get("hits", [])
    if hits:
        m = hits[0]["_source"]
        print(
            f"SPEED  events={m['events']} alerts={m['alerts']} tp={m['tp']} fp={m['fp']} fn={m['fn']} "
            f"precision={fmt(m['precision'])} recall={fmt(m['recall'])} f1={fmt(m['f1'])} "
            f"tps={fmt(m['events_per_sec'])}"
        )
        print(f"       alerts by rule: {m.get('alerts_by_rule')}")
    evals = get(
        f"{es}/batch_view/_search",
        {"size": 5, "query": {"term": {"kind": "rule_eval"}}, "sort": [{"run_at": "desc"}]},
    )
    for hit in evals.get("hits", {}).get("hits", []):
        d = hit["_source"]
        print(
            f"BATCH  {d['rule']:<9} alerts={d['alerts']} precision={fmt(d['precision'])} "
            f"recall={fmt(d['recall'])} ({d['detected']}/{d['incidents']} incidents)"
        )
    return ok


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--webhdfs", default="http://localhost:9870")
    args = p.parse_args()
    try:
        ok = check_hdfs(args.webhdfs) & check_es(args.es)
    except urllib.error.URLError as exc:
        print(f"unreachable: {exc}")
        return 1
    print("OK" if ok else "INCOMPLETE")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
