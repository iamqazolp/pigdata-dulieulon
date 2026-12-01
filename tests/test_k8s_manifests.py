import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
K8S_BASE = ROOT / "deploy" / "k8s" / "base"
K8S_OPS = ROOT / "deploy" / "k8s" / "operators"


def load_yaml_docs(path: Path) -> list[dict]:
    """Parse multi-document YAML via system Ruby Psych (stdlib on macOS) or PyYAML."""
    try:
        import yaml  # type: ignore

        return [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d is not None]
    except ImportError:
        if not shutil.which("ruby"):
            pytest.skip("neither PyYAML nor ruby is installed")
        out = subprocess.check_output(
            ["ruby", "-ryaml", "-rjson", "-e", "puts JSON.generate(YAML.load_stream(ARGF.read).compact)", str(path)],
            text=True,
        )
        return json.loads(out)


def test_kustomization_lists_every_base_manifest():
    kust = load_yaml_docs(K8S_BASE / "kustomization.yaml")[0]
    resources = set(kust["resources"])
    actual = {p.name for p in K8S_BASE.glob("*.yaml") if p.name != "kustomization.yaml"}
    assert resources == actual


def test_kafka_base_and_strimzi_use_ha_replication():
    docs = load_yaml_docs(K8S_BASE / "kafka.yaml")
    sts = next(d for d in docs if d["kind"] == "StatefulSet")
    assert sts["spec"]["replicas"] >= 3
    env = {e["name"]: e["value"] for e in sts["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert int(env["KAFKA_DEFAULT_REPLICATION_FACTOR"]) >= 2
    assert int(env["KAFKA_MIN_INSYNC_REPLICAS"]) >= 2

    strimzi = load_yaml_docs(K8S_OPS / "strimzi-kafka.yaml")
    pool = next(d for d in strimzi if d["kind"] == "KafkaNodePool")
    topic = next(d for d in strimzi if d["kind"] == "KafkaTopic")
    assert pool["spec"]["replicas"] >= 3
    assert topic["spec"]["partitions"] >= 6
    assert topic["spec"]["replicas"] >= 2


def test_spark_jobs_and_cronjob_are_configured():
    jobs = load_yaml_docs(K8S_BASE / "jobs.yaml")
    kinds = {d["metadata"]["name"]: d["kind"] for d in jobs}
    assert kinds == {"hdfs-sink": "Deployment", "speed-layer": "Deployment", "batch-layer": "CronJob"}

    cron = next(d for d in jobs if d["kind"] == "CronJob")
    assert cron["spec"]["schedule"] == "0 * * * *"
    assert cron["spec"]["concurrencyPolicy"] == "Forbid"

    spark_ops = load_yaml_docs(K8S_OPS / "spark-operator.yaml")
    op_kinds = {d["metadata"]["name"]: d["kind"] for d in spark_ops}
    assert op_kinds["pigdata-speed-layer"] == "SparkApplication"
    assert op_kinds["pigdata-batch-layer"] == "ScheduledSparkApplication"


def test_producers_and_serving_manifests_have_resource_limits():
    for path in list(K8S_BASE.glob("*.yaml")) + list(K8S_OPS.glob("*.yaml")):
        for doc in load_yaml_docs(path):
            assert "apiVersion" in doc and "kind" in doc
            if doc["kind"] in ("Deployment", "StatefulSet"):
                containers = doc["spec"]["template"]["spec"]["containers"]
                for c in containers:
                    assert "limits" in c.get("resources", {}), f"{path.name}:{c['name']} missing limits"


def test_grafana_dashboard_and_setup_script_are_valid():
    dash = json.loads((ROOT / "deploy/grafana/dashboards/pigdata.json").read_text(encoding="utf-8"))
    titles = {p["title"] for p in dash["panels"]}
    assert {"Throughput (TPS)", "Live Precision / Recall / F1", "Top Suspicious Addresses", "Latest Alerts"} <= titles

    subprocess.run(["bash", "-n", str(ROOT / "deploy/k8s/setup-k3s.sh")], check=True)
