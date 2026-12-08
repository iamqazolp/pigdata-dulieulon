# PigData — Real-Time Financial Transaction Analysis & Fraud Detection

> **IT4931 — Lưu trữ và Xử lý Dữ liệu lớn (Big Data Storage & Processing)** · GVHD: Nguyễn Thị Trang
> End-to-end **Closed-Loop Lambda Architecture** combining **Apache Kafka 4.3 KRaft**, **Apache Spark 4.3 (Structured Streaming + MLlib)**, **HDFS 3.4 Parquet**, **Elasticsearch 8.19**, **Grafana**, **Docker Compose (Dev/HA)**, and **Kubernetes (K3s)** for real-time + batch fraud detection on live Binance & Bitcoin transaction streams.

![PigData Fraud Monitor Dashboard](docs/charts/dashboard_desktop.png)

---

## Highlights & Empirical Results

| Dimension | Verified Result | Evidence |
| --- | --- | --- |
| **Live Soak Test** | **1,327,457** live events over **13+ hours**, **0** schema errors | `docs/REPORT.md` |
| **Hybrid Detection (Rule + Spark MLlib)** | **RandomForest:** `95.8%` F1 · `100.0%` Incident Recall · `98.1%` AUC-PR *(Rule baseline: `93.5%` F1 · `89.4%` Recall · `98.1%` Precision)* | [docs/charts/ml_comparison.png](docs/charts/ml_comparison.png) |
| **Kafka Partition Balance** | `34.1% / 32.5% / 33.4%` across 3 partitions *(down from `85.2%` skew)* | `ingestion/producer.py` |
| **Peak Throughput & Scaling** | **32,135 ev/s** (`8×` replay) · **2.71×** speedup (`1 → 6` Spark cores) | [docs/charts/scalability_spark.png](docs/charts/scalability_spark.png) |
| **Fault Tolerance (Crash Recovery)** | **12,000 / 12,000** events preserved (**0 lost · 0 duplicates · 2.47s** recovery) | [docs/charts/fault_tolerance.png](docs/charts/fault_tolerance.png) |
| **Automated Test Suite** | **66 passing tests** (`pytest -q tests/`) | `tests/` |

---

## System Architecture (Closed-Loop Lambda + Hybrid Rule & MLlib)

```mermaid
flowchart LR
    subgraph S1["1. Ingestion (Python asyncio)"]
        B["Binance WS\n20 USDT @trade (~96%)"]
        BC["Blockchain.info WS\nBitcoin UTXO (~2%)"]
        FI["Fraud Injector\n4 patterns (~2%)"]
        PS["PaySim CSV\nOffline fallback"]
    end

    subgraph S2["2. Queue (Kafka 4.3 KRaft)"]
        K["Topic: transactions\nDev: 1 broker, 3p\nHA/K3s: 3 brokers, 6p"]
    end

    subgraph S3["3. Decode & Enrich"]
        D["streaming/schema.py\n10-field schema + event_time\n+ asset + incident_key"]
    end

    subgraph S4["4. Storage, Batch & MLlib (1h)"]
        HS["hdfs-sink (30s)\nParquet date/hour UTC"]
        HDFS["HDFS Master Dataset\n/pigdata/events + models"]
        BT["batch/run.py (1h)\nHourly · Eval · F1-Tune\nRF / GBT Training"]
    end

    subgraph S5["5. Speed Layer (10s · 5 Queries)"]
        Q1["amount (Broadcast F1)"]
        Q2["window (burst + smurfing · update)"]
        Q3["relay (self-join <=60s)"]
        Q4["ml (Spark MLlib RF)"]
        Q5["traffic (LiveScore P/R/F1)"]
    end

    subgraph S6["6. Serving & UI"]
        ES["Elasticsearch 8.19\n5 indices"]
        UI["Dashboard :3000\nGrafana :3001"]
    end

    B & BC & FI & PS --> K --> D
    D --> HS --> HDFS --> BT --> ES
    D --> Q1 & Q2 & Q3 & Q4 & Q5 --> ES --> UI
    ES -. "ThresholdCache (5m)" .-> Q1
    HDFS -. "ModelCache (15m)" .-> Q4
    HDFS -. "batch/replay.py (xN)" .-> K
```

### How the Pipeline Works
1. **Unified 10-Field Data Model (`ingestion/schema.py`):** Normalizes live Binance `@trade` ticks (20 USDT pairs), Bitcoin mempool UTXO transfers, and controlled ~2% ground-truth attacks (`large_amount`, `burst`, `smurfing`, `rapid_relay`) into a single 10-field JSON schema (`event_id`, `timestamp`, `source`, `sender`, `receiver`, `amount`, `price`, `type`, `is_injected`, `fraud_pattern`).
2. **Decoupled Fan-Out via Kafka KRaft (`ingestion/producer.py`):** Binance routes by `event_id` for even 3-partition load balancing (`34.1% / 32.5% / 33.4%`); wallet transfers route by `sender` to preserve per-wallet event order. Both `hdfs-sink` and `speed-layer` maintain independent HDFS checkpoint offsets.
3. **Immutable Master Dataset & Hourly Batch (`batch/`):** `hdfs-sink` batches events every `30s` into Snappy-compressed Parquet partitioned by `date/hour` (UTC). Every hour, `batch/run.py` computes hourly stats, evaluates historical rules, runs **F1-optimal quantile tuning** (`p99.0 → p99.99` per asset), and trains leak-free **Spark MLlib** models (`RandomForestClassifier` & `GBTClassifier`) on 11 purely observable behavioral features (incident-grouped 80/20 split, inverse class weights).
4. **Two Closed Feedback Loops into Speed Layer (`streaming/job.py`):**
   - **Loop 1 (`5m` / `300s`):** `ThresholdCache` reloads F1-tuned asset thresholds from Elasticsearch `thresholds` for zero-shuffle `BroadcastHashJoin` scoring.
   - **Loop 2 (`15m` / `900s`):** `ModelCache` reloads the winning Spark MLlib `PipelineModel` from HDFS `/pigdata/models/fraud_ml` for live Query #5 (`ml`, `fraud_prob >= 0.65`) running alongside the 4 deterministic rules.
5. **Serving & Observability (`serving/`, `deploy/grafana/`):** 5 explicit-mapped Elasticsearch indices (`alerts`, `metrics`, `realtime_view`, `batch_view`, `thresholds`) power the minimal PigData Dashboard (`:3000`, with `All / Amount / Burst / Smurfing / Relay / ML` filtering and offline snapshot fallback) and auto-provisioned Grafana (`:3001`).

---

## Spark MLlib vs Rule-Based & Benchmarks

| Model / Strategy (Holdout: 4,987 events / 47 incidents incl. borderline evasions) | Precision | Incident Recall | F1 | AUC-ROC | AUC-PR |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Rule-Based (4 deterministic rules)** | **98.1%** (`1 FP`) | 89.4% (`42/47`) | 93.5% | — | — |
| **Spark MLlib `RandomForest`** *(selected)* | 92.0% (`12 FP`) | **100.0%** (`47/47`) | **95.8%** | 99.95% | **98.1%** |
| **Spark MLlib `GBTClassifier`** | 92.0% | **100.0%** (`47/47`) | **95.8%** | 99.96% | 96.2% |
| **Hybrid (`Rule OR ML`)** | — | **100.0%** (`47/47`) | — | — | — |

<p align="center">
  <img src="docs/charts/ml_comparison.png" alt="Rule-Based vs Spark MLlib Comparison" width="90%" />
</p>

<p align="center">
  <img src="docs/charts/scalability_spark.png" alt="Spark Scalability & Replay Stress Test" width="48%" />
  <img src="docs/charts/fault_tolerance.png" alt="Checkpoint Fault-Tolerance Recovery" width="48%" />
</p>

---

## Quick Start

### 1. Local Development Stack (15 Containers · Fits 6 GB RAM)
```bash
docker compose up -d --build
```

| Service | Host URL / Port | Purpose |
| --- | --- | --- |
| **PigData Dashboard** | `http://localhost:3000` | Live KPIs, Precision/Recall/F1, Top Addresses, Filterable Alerts (`Rule + ML`), Thresholds |
| **Grafana** | `http://localhost:3001` | Auto-provisioned Elasticsearch time-series dashboard |
| **Spark Master UI** | `http://localhost:8080` | Active streaming apps, worker cores & executor memory |
| **Kafka UI** | `http://localhost:8081` | Topic `transactions`, partitions, offsets & live payloads |
| **HDFS NameNode UI** | `http://localhost:9870` | `/pigdata/events`, `/pigdata/checkpoints`, `/pigdata/models/fraud_ml` |
| **Elasticsearch** | `http://localhost:9200` | 5 serving indices (`alerts`, `metrics`, `realtime_view`, `batch_view`, `thresholds`) |
| **Kafka External** | `localhost:19092` | Host producer/consumer access (e.g., `batch/replay.py`, `paysim`) |

### 2. High-Availability 3-Broker KRaft Overlay
```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d
```
Runs a 3-broker Kafka KRaft quorum (`6` partitions, `RF=2`, `min.insync.replicas=2` — CP durability; set `KAFKA_REPLICATION_FACTOR=3` for uninterrupted writes under single-broker loss) and 2 Spark workers.

### 3. Kubernetes (K3s 3-Node Cluster + Operators)
```bash
kubectl apply -k deploy/k8s/base
```
See [deploy/k8s/README.md](deploy/k8s/README.md) and [deploy/k8s/setup-k3s.sh](deploy/k8s/setup-k3s.sh) for full K3s provisioning, StatefulSets/PVCs, `podAntiAffinity`, PodDisruptionBudgets, hourly Batch `CronJob`, and Strimzi / Spark / ECK operator manifests.

### 4. Offline Fallback & Historical Replay
```bash
# Replay real HDFS Parquet history shifted to current wall-clock time at 8x speed
uv run python -m batch.replay --shift-to-now --multiplier 8

# Offline PaySim CSV ingestion fallback (no internet required)
uv run python -m ingestion --source paysim --rate 100

# Standalone Dashboard preview (serves snapshot fallback if ES is down)
uv run python -m serving.dashboard
```

---

## Testing & Reproducing Benchmarks

```bash
# Sync dependencies (Python 3.11 + PySpark 4.3 + NumPy + pytest)
uv sync

# Run all 66 unit & integration tests (schema, rules, MLlib zero-leakage, batch, serving, charts)
uv run pytest -q tests/

# Reproduce Spark MLlib benchmark & comparison chart
uv run python scripts/benchmark_ml.py

# Reproduce Spark scalability (1c->6c, 1x->8x) & checkpoint crash-recovery benchmarks
uv run python scripts/benchmark_phase7.py
```

---

## Repository Structure

```text
pigdata/
├── ingestion/               # Asyncio WebSocket producers (Binance, Bitcoin), Fraud Injector, PaySim, Kafka producer
├── streaming/               # Spark 4.3 schema decode/enrich, 4 fraud rules, LiveScore metrics, 5-query Speed Layer
├── batch/                   # HDFS Parquet sink, hourly batch analytics + F1 tuning, Spark MLlib (ml.py), HDFS replay
├── serving/                 # Elasticsearch 5-index setup & bulk upsert, Dashboard HTTP API & minimal static UI
├── deploy/                  # Spark Dockerfile, Grafana auto-provisioning, Kubernetes K3s manifests & operators
├── scripts/                 # Phase 7 scalability/fault-tolerance benchmarks & Spark MLlib benchmark runner
├── tests/                   # 66 automated tests across 10 test modules
├── docs/
│   ├── walkthrough.html     # Interactive Vietnamese Architecture, Dataflow, 74-term Glossary & 52-Q&A Guide
│   ├── WALKTHROUGH_VN.md    # Full Markdown companion to the interactive walkthrough
│   ├── REPORT.md            # Technical report with empirical measurements & charts
│   ├── DEMO.md              # Live defense demo runbook
│   ├── benchmarks/          # Raw JSON benchmark outputs (ml_results.json, phase7_results.json)
│   └── charts/              # Dashboard screenshots & benchmark SVGs/PNGs
├── docker-compose.yml       # 15-service single-host Dev stack (tuned for 6 GB RAM)
├── docker-compose.ha.yml    # 3-broker Kafka KRaft + 2 Spark workers HA overlay
└── PLAN.md                  # Phase 0–8 + MLlib implementation plan & status
```

---

## Documentation & Interactive Walkthrough

- **Interactive Walkthrough (Vietnamese — recommended, open in browser):** [docs/walkthrough.html](docs/walkthrough.html)
  - Plain-Vietnamese 2-minute overview, searchable **74-term glossary** with click-to-explain popovers across the entire page, **Data & Dataflow** deep dive, **block-by-block & arrow-by-arrow Architecture breakdown**, **4-rule numerical walkthrough**, **Spark MLlib**, **Technology Trade-offs & Limitations**, **10-point 20/80 cheat sheet**, and **52 searchable defense Q&As**.
  - Open locally: `open docs/walkthrough.html`
- **Markdown Walkthrough:** [docs/WALKTHROUGH_VN.md](docs/WALKTHROUGH_VN.md)
- **Final Academic Report PDF (Vietnamese — HUST IT4931, 24 pages):** [docs/Bao_cao_IT4931_PigData.pdf](docs/Bao_cao_IT4931_PigData.pdf)
- **Final Academic Report Word (Vietnamese — HUST IT4931, 28 pages, monochrome black-and-white):** [docs/Bao_cao_IT4931_PigData.docx](docs/Bao_cao_IT4931_PigData.docx)
- **Technical Report (Markdown):** [docs/REPORT.md](docs/REPORT.md)
- **Demo Runbook:** [docs/DEMO.md](docs/DEMO.md)
- **UI Audit Log:** [docs/IMPECCABLE_CRITIQUE.md](docs/IMPECCABLE_CRITIQUE.md)
