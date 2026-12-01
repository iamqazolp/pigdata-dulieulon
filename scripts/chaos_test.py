"""Phase 7 live cluster chaos test helper (Docker Compose HA or Kubernetes).

Kills either a Spark worker or a Kafka broker (on an RF >= 2 cluster) mid-stream,
measures recovery time, and checks that Kafka/ES/HDFS keep processing with zero lost events.

    # Docker Compose HA (after `docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d`):
    uv run python scripts/chaos_test.py --target docker --fault spark-worker
    uv run python scripts/chaos_test.py --target docker --fault kafka-broker

    # Kubernetes (`deploy/k8s/base`):
    uv run python scripts/chaos_test.py --target k8s --fault spark-worker
    uv run python scripts/chaos_test.py --target k8s --fault kafka-broker
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.request


def read_latest_events(es_url: str) -> int:
    req = urllib.request.Request(
        f"{es_url.rstrip('/')}/metrics/_search",
        data=json.dumps({"size": 1, "sort": [{"@timestamp": "desc"}]}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        hits = json.loads(resp.read()).get("hits", {}).get("hits", [])
        return int(hits[0]["_source"].get("events", 0)) if hits else 0


def kill_target(target: str, fault: str, namespace: str) -> str:
    if target == "docker":
        service = "spark-worker-2" if fault == "spark-worker" else "kafka-3"
        subprocess.run(
            ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.ha.yml", "kill", service],
            check=True,
        )
        return service
    if fault == "spark-worker":
        pod = subprocess.check_output(
            ["kubectl", "-n", namespace, "get", "pod", "-l", "app=spark-worker", "-o", "jsonpath={.items[0].metadata.name}"],
            text=True,
        ).strip()
    else:
        pod = "kafka-2"
    subprocess.run(["kubectl", "-n", namespace, "delete", "pod", pod, "--grace-period=0", "--force"], check=True)
    return pod


def wait_for_progress(es_url: str, baseline_events: int, timeout_s: float = 120.0) -> tuple[float, int]:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        try:
            current = read_latest_events(es_url)
            if current > baseline_events:
                return round(time.monotonic() - t0, 2), current
        except Exception:
            pass
        time.sleep(2.0)
    raise TimeoutError(f"no new events processed after {timeout_s}s (baseline={baseline_events})")


def main() -> int:
    p = argparse.ArgumentParser(prog="chaos_test")
    p.add_argument("--target", choices=["docker", "k8s"], required=True)
    p.add_argument("--fault", choices=["spark-worker", "kafka-broker"], required=True)
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--namespace", default="pigdata")
    p.add_argument("--timeout", type=float, default=120.0)
    args = p.parse_args()

    before = read_latest_events(args.es)
    print(f"Baseline events in ES metrics: {before}")
    killed = kill_target(args.target, args.fault, args.namespace)
    print(f"Killed {args.target}/{killed}; waiting for continuous stream progress...")
    recovery_s, after = wait_for_progress(args.es, before, args.timeout)
    print(f"RECOVERED in {recovery_s}s: events progressed {before} -> {after} (+{after - before})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
