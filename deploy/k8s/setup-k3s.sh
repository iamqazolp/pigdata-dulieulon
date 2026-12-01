#!/usr/bin/env bash
# Deploy PigData onto a multi-node local Kubernetes cluster (k3d / K3s or Minikube).
# Usage:
#   ./deploy/k8s/setup-k3s.sh [k3d|minikube] [--operators]
set -euo pipefail

PROVIDER="${1:-k3d}"
USE_OPERATORS="${2:-}"
CLUSTER_NAME="pigdata"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

echo "[1/4] Building local container images..."
docker build -t pigdata-ingest:latest -f "${ROOT_DIR}/ingestion/Dockerfile" "${ROOT_DIR}"
docker build -t pigdata-spark:latest -f "${ROOT_DIR}/deploy/spark/Dockerfile" "${ROOT_DIR}"
docker build -t pigdata-dashboard:latest -f "${ROOT_DIR}/serving/Dockerfile" "${ROOT_DIR}"

echo "[2/4] Bootstrapping multi-node cluster (${PROVIDER}: 1 control-plane + 2 workers)..."
if [[ "${PROVIDER}" == "k3d" ]]; then
  k3d cluster list | grep -q "^${CLUSTER_NAME} " || \
    k3d cluster create "${CLUSTER_NAME}" --servers 1 --agents 2 \
      -p "30300:30300@agent:0" -p "30301:30301@agent:0"
  k3d image import pigdata-ingest:latest pigdata-spark:latest pigdata-dashboard:latest -c "${CLUSTER_NAME}"
elif [[ "${PROVIDER}" == "minikube" ]]; then
  minikube status -p "${CLUSTER_NAME}" >/dev/null 2>&1 || \
    minikube start -p "${CLUSTER_NAME}" --nodes 3 --cpus 2 --memory 2200
  minikube image load -p "${CLUSTER_NAME}" pigdata-ingest:latest
  minikube image load -p "${CLUSTER_NAME}" pigdata-spark:latest
  minikube image load -p "${CLUSTER_NAME}" pigdata-dashboard:latest
else
  echo "Unknown provider: ${PROVIDER} (expected k3d or minikube)" >&2
  exit 1
fi

echo "[3/4] Applying Kubernetes manifests..."
if [[ "${USE_OPERATORS}" == "--operators" ]]; then
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/base/namespace.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/base/configmap.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/base/hdfs.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/operators/strimzi-kafka.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/operators/eck-elastic.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/operators/spark-operator.yaml"
  kubectl apply -f "${ROOT_DIR}/deploy/k8s/base/producers.yaml"
else
  kubectl apply -k "${ROOT_DIR}/deploy/k8s/base"
fi

echo "[4/4] Waiting for core pods in namespace pigdata..."
kubectl -n pigdata get pods -o wide
echo "Dashboard NodePort: http://localhost:30300  |  Grafana NodePort: http://localhost:30301"
