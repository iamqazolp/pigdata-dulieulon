# Kubernetes Deployment (Phase 6)

PigData ships with two deployment modes for a multi-node **K3s** (`k3d`) or **Minikube** cluster (1 control-plane + 2 worker nodes):

1. **`deploy/k8s/base/` (Kustomize, zero-operator):** Deploys a 3-broker Kafka KRaft `StatefulSet` (`RF=2`, `min.insync.replicas=2`, `6` partitions), HDFS (`NameNode` + 2 `DataNode`s), Spark Master + 2 scalable Workers (with `PodDisruptionBudget`), Elasticsearch, Grafana, the PigData Dashboard, 3 producer `Deployment`s, `hdfs-sink` & `speed-layer` `Deployment`s, and `batch-layer` as an hourly `CronJob`.
2. **`deploy/k8s/operators/` (Operator CRDs):** Production CRDs for **Strimzi** (`Kafka` + `KafkaNodePool` + `KafkaTopic`), **Spark Operator** (`SparkApplication` + `ScheduledSparkApplication`), and **ECK** (`Elasticsearch` + `Kibana`).

## Quick Start (Multi-Node K3s via `k3d`)

```bash
chmod +x deploy/k8s/setup-k3s.sh
./deploy/k8s/setup-k3s.sh k3d
```

Or deploy onto an existing cluster directly:

```bash
kubectl apply -k deploy/k8s/base
kubectl -n pigdata get pods,svc,cronjobs -o wide
```

## Scaling & Chaos Commands (Phase 7 on K8s)

```bash
# Scale Spark workers 2 -> 3
kubectl -n pigdata scale deployment spark-worker --replicas=3

# Kill a Spark worker mid-stream (Deployment recreates it automatically)
kubectl -n pigdata delete pod -l app=spark-worker --field-selector=status.phase=Running --wait=false

# Kill a Kafka broker mid-stream (RF=2, min ISR=2 keeps traffic flowing)
kubectl -n pigdata delete pod kafka-2 --grace-period=0 --force
```

## Accessing Services

- **PigData Dashboard:** `http://localhost:30300` (or `kubectl -n pigdata port-forward svc/dashboard 3000:3000`)
- **Grafana:** `http://localhost:30301`
- **Spark Master UI:** `kubectl -n pigdata port-forward svc/spark-master 8080:8080`
- **HDFS NameNode UI:** `kubectl -n pigdata port-forward svc/namenode 9870:9870`
