# Plan: Real-time Financial Transaction Analysis & Fraud Detection on Big Data

IT4931 · Lưu trữ và xử lý dữ liệu lớn · GVHD: Nguyễn Thị Trang

## 1. Goal

Build a Lambda-architecture system that ingests a live public transaction stream (Binance / Blockchain WebSocket), mixes in ~2% labeled synthetic fraud, detects fraud in real time, runs periodic batch analysis, and shows results on a dashboard. Deploy on Kubernetes and demonstrate scalability and fault tolerance.

## 2. Architecture

```mermaid
flowchart LR
    WS["Binance / Blockchain WebSocket (98%)"] --> K[Kafka]
    FI["Fraud Injector (2%)"] --> K
    K --> SP["Speed layer: Spark Structured Streaming"]
    K --> HD["HDFS (Parquet, time-partitioned)"]
    HD --> BT["Batch layer: Spark batch jobs"]
    SP --> ES[Elasticsearch]
    BT --> ES
    ES --> DB["Kibana / Grafana"]
```

| Component | Technology | Role |
|---|---|---|
| Sources | Binance / Blockchain WebSocket | Real events (98%) |
| Fraud Injector | Python producer | Labeled fraud samples (2%) |
| Message queue | Kafka | Decouple producers from analytics |
| Speed layer | Spark Structured Streaming | Real-time rule + MLlib detection |
| Batch layer | Spark on HDFS Parquet | Periodic stats, threshold tuning, MLlib training |
| Serving | Elasticsearch | Real-time view + batch view |
| Dashboard | Kibana / Grafana | Monitoring and alerts |
| Platform | K3s / Minikube | Multi-node deployment |
| Fallback data | PaySim (Kaggle, 6.5M rows, 0.13% fraud) | Replayed as a simulated stream |

## 3. Unified event schema (Kafka topic `transactions`)

| Field | Type | Description |
|---|---|---|
| `event_id` | string | Unique event ID |
| `timestamp` | timestamp (ms) | Event time |
| `source` | enum | `binance` \| `blockchain` \| `injector` |
| `sender` | string | Wallet address or trading pair |
| `receiver` | string | Wallet address or trading pair |
| `amount` | double | Volume / value |
| `price` | double | Price (if applicable) |
| `type` | string | Event type (trade, transfer, ...) |
| `is_injected` | bool | Ground-truth label |
| `fraud_pattern` | string \| null | `large_amount`, `burst`, `smurfing`, `rapid_relay`, ... |

## 4. Phases

### Phase 0: Setup (week 1)
- [x] Repo layout: `ingestion/`, `streaming/`, `batch/`, `serving/`, `deploy/`, `docs/`, `scripts/`, `tests/`
- [x] Docker Compose dev stack: Kafka, HDFS (namenode + datanode), Spark, Elasticsearch, Dashboard & Grafana (`docker-compose.yml`, `docker-compose.ha.yml`)
- [x] Choose language (PySpark 4.3.0) and pin versions (`pyproject.toml`, `uv.lock`)

### Phase 1: Ingestion (week 2)
- [x] Binance WebSocket connector (`ingestion/sources/binance.py`, 20 USDT `@trade` streams)
- [x] Blockchain WebSocket connector (`ingestion/sources/blockchain.py`, unconfirmed transactions)
- [x] Normalizer to the unified schema, then publish to Kafka (`ingestion/schema.py`, `ingestion/producer.py`)
- [x] Reconnect / backoff handling for connection limits (`ingestion/sources/ws.py`)
- [x] PaySim replay producer (`ingestion/sources/paysim.py`, fallback source, configurable rate)

### Phase 2: Fraud Injector (week 2)
- [x] Inject ~2% of total traffic with `is_injected=true` and a `fraud_pattern` (`ingestion/sources/injector.py`)
- [x] Patterns:
  - `large_amount`: amount far above normal distribution
  - `burst`: many events from one address within 3–5 minutes
  - `smurfing`: one large amount split into many small transfers
  - `rapid_relay`: funds chained quickly across several addresses
- [x] Configurable injection ratio and pattern mix (`--rate`, credit-weighted scheduler)

### Phase 3: Storage + Batch layer (week 3)
- [x] Kafka → HDFS sink: Parquet, partitioned by `date/hour`, replayable (`batch/hdfs_sink.py`, `batch/replay.py`)
- [x] Spark batch jobs (scheduled, e.g. hourly) (`batch/run.py --every 3600`, `batch/jobs.py`):
  - Volume / count per hour and per source
  - Alert rate per fraud pattern
  - Precision / recall of rules on historical data
  - Recompute thresholds (e.g. 99th percentile of amount per symbol)
  - Train leak-free Spark MLlib classifiers (`RandomForestClassifier` & `GBTClassifier`, 11 behavioral features, `batch/ml.py`), save winning `PipelineModel` to HDFS `/pigdata/models/fraud_ml`, and publish Rule vs ML vs Hybrid comparison (`kind="ml_eval"`) to ES `batch_view`
- [x] Write batch view to Elasticsearch; publish thresholds & ML model for the speed layer (`batch_view`, `thresholds`, HDFS model)

### Phase 4: Speed layer (weeks 3–4)
- [x] Spark Structured Streaming consumer from Kafka with checkpointing (`streaming/job.py` — 5 parallel checkpointed queries: `amount`, `window`, `relay`, `ml`, `traffic`)
- [x] Rules (`streaming/rules.py`, shared with the batch layer) + live Spark MLlib scoring (`ModelCache` reloading HDFS model every 15m):
  - Amount / volume above threshold
  - Per-address frequency burst in a 3–5 min sliding window (with watermark)
  - Split / rapid relay detection across addresses
- [x] Emit alerts to Elasticsearch (`alerts` index)
- [x] Compute live TP/FP/FN against `is_injected` → precision / recall (`streaming/metrics.py`, `metrics` index)
- [x] No balance-based rules (live sources have no account balance)

**Running phases 3–4:** `docker compose up -d --build` starts HDFS, Elasticsearch, a Spark master/worker and the
`hdfs-sink`, `speed-layer` and `batch-layer` jobs next to the ingestion services; `uv run python scripts/check_layers.py`
reports what each layer has produced. Spark UI: http://localhost:8080, HDFS UI: http://localhost:9870.

### Phase 5: Serving + Dashboard (week 5)
- [x] Elasticsearch indices: `realtime_view`, `batch_view`, `alerts`, `metrics`, `thresholds` (`serving/es.py`, `streaming/job.py`)
- [x] Dashboard panels (`serving/dashboard.py` on `:3000` + auto-provisioned Grafana on `:3001` under `deploy/grafana/`):
  - Throughput (TPS) over time
  - Latest alerts (count + list + rule filter)
  - Live precision / recall / F1
  - Top suspicious addresses
- [x] UI verified clean & minimal via `impeccable detect` (0 findings, 0 advisories; `docs/IMPECCABLE_CRITIQUE.md`)

### Phase 6: Kubernetes deployment (week 6)
- [x] Multi-node K3s (`k3d`) / Minikube setup script & guide (`deploy/k8s/setup-k3s.sh`, `deploy/k8s/README.md`)
- [x] Deploy Kafka (3-broker KRaft `StatefulSet` + Strimzi CRDs, RF=2, 6 partitions), Spark (standalone + `spark-operator` CRDs), HDFS (`NameNode` + 2 `DataNode`s), Elasticsearch/Kibana/Grafana (`deploy/k8s/base/`, `deploy/k8s/operators/`)
- [x] Producers and jobs as Deployments / hourly `CronJob` (`deploy/k8s/base/producers.yaml`, `deploy/k8s/base/jobs.yaml`)

### Phase 7: Scalability & fault-tolerance tests (week 7)
- [x] Scalability (`scripts/benchmark_phase7.py`, `batch/replay.py --multiplier`, `docs/benchmarks/phase7_results.json`, `docs/charts/scalability_spark.svg`):
  - Raise load 1×→8× (10k→80k events) via replay: throughput reaches `32,135 ev/s`
  - Measure throughput and latency across Spark parallelism `1c/3p → 6c/6p`: `9,967 → 26,980 ev/s` (`2.71×` speedup)
- [x] Fault tolerance (`scripts/benchmark_phase7.py`, `scripts/chaos_test.py`, `docker-compose.ha.yml`, `docs/charts/fault_tolerance.svg`):
  - Mid-stream Spark crash & checkpoint recovery: `12,000 in == 12,000 out` (`0` lost, `0` duplicates, `2.47s` recovery, `21/21` alerts)
  - Live cluster chaos runner for killing a Spark worker or Kafka broker (`RF ≥ 2`) mid-stream

### Phase 8: Report & demo (week 8)
- [x] Architecture, design decisions, and test results with charts (`docs/REPORT.md`, `docs/charts/`)
- [x] Live demo script (`docs/DEMO.md`) & full Vietnamese end-to-end walkthrough (`docs/WALKTHROUGH_VN.md`)
- [x] State limitations clearly (see §6 & `docs/REPORT.md` §5)

## 5. Evaluation metrics

| Metric | How |
|---|---|
| Precision / Recall / F1 | Alerts vs. `is_injected` labels, live and per batch |
| Throughput (TPS) | Events/sec through Kafka and Spark |
| End-to-end latency | `alert_time - event timestamp` |
| Recovery | Time to recover + lost-event count after node/broker failure |

## 6. Risks & caveats

| Risk | Mitigation |
|---|---|
| No account balance in live data | Drop PaySim-style balance rules |
| Internet dependency / rate limits | Record stream to HDFS, replay for tests; PaySim fallback |
| 2% fraud is unrealistically high | State clearly it is synthetic, for evaluation only |
| Two sources with different formats | Normalize to one schema before Kafka |
| Scope | Public on-chain/exchange events, not bank transactions |

## 7. Decisions Made
- **Engine:** PySpark 4.3.0 (Python 3.11 + `uv`)
- **Dashboard:** Custom minimal PigData Dashboard (`serving/dashboard.py`, `:3000`) + auto-provisioned Grafana (`:3001`), plus ECK Kibana CRD in `deploy/k8s/operators/`
- **Sources:** Dual live sources — Binance (20 USDT pairs for volume & amount rules) + Blockchain (live BTC UTXO graph for wallet rules) + ~2% synthetic Fraud Injector + PaySim CSV fallback
