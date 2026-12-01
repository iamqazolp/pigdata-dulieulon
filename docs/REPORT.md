# Báo cáo Đồ án: Phân tích Giao dịch Tài chính và Phát hiện Gian lận Thời gian thực trên Nền tảng Big Data

- **Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu lớn
- **Giảng viên hướng dẫn:** Nguyễn Thị Trang
- **Kho mã nguồn:** `pigdata` (Phases 0–8 hoàn thiện)

---

## 1. Mục tiêu và Bài toán

Các hệ thống phát hiện gian lận thử nghiệm thường rơi vào một trong hai cực đoan:
1. Chỉ đọc tập dữ liệu tĩnh (như PaySim CSV trên Kaggle) — có nhãn nhưng không phản ánh bản chất luồng thời gian thực (biến động tốc độ, ngắt kết nối WebSocket, trễ sự kiện).
2. Chỉ đọc luồng công khai từ sàn/blockchain — có vận tốc thực tế nhưng hoàn toàn không có nhãn gian lận (`ground-truth`), nên không thể đo `Precision`, `Recall`, `F1`.

**Giải pháp của PigData:** Xây dựng hệ thống **kiến trúc Lambda** hoàn chỉnh kết hợp **~98% luồng sự kiện thật** (Binance `@trade` 20 cặp USDT + Bitcoin `unconfirmed_sub`) trộn với **~2% giao dịch gian lận tổng hợp có nhãn (`is_injected=true`)** theo 4 kịch bản gian lận thực tế, đồng thời duy trì bộ phát lại **PaySim CSV** và **HDFS Parquet Replay** làm phương án dự phòng và thử tải.

---

## 2. Kiến trúc Tổng thể (Lambda Architecture)

```mermaid
flowchart LR
    B["Binance WS (20 USDT pairs)"] --> N["Normalizer & Key Router"]
    BC["Blockchain WS (BTC UTXO)"] --> N
    FI["Fraud Injector (~2%, 4 patterns)"] --> N
    PS["PaySim CSV Replay (Fallback)"] --> N

    N --> K["Apache Kafka KRaft<br/>topic: transactions (3/6p, RF=2 HA)"]

    K --> SP["Speed Layer<br/>Spark 4.3 Structured Streaming<br/>4 checkpointed queries"]
    K --> SINK["HDFS Sink<br/>Parquet date/hour (UTC)"]
    SINK --> HDFS["HDFS Master Dataset"]
    HDFS --> REP["HDFS Replay (--shift-to-now)"] -.-> K
    HDFS --> BT["Batch Layer (Hourly)<br/>Volume · Eval · F1 Threshold Tuning"]

    SP --> ES["Elasticsearch<br/>alerts · metrics · realtime_view · batch_view · thresholds"]
    BT --> ES
    ES -. "Reload thresholds (5m)" .-> SP
    ES --> UI["PigData Dashboard (:3000)<br/>& Grafana (:3001)"]
```

| Tầng | Công nghệ | Vai trò & Mã nguồn |
|---|---|---|
| Ingestion | Python 3.11 (`asyncio`, `websockets`, `aiokafka`) | Thu thập, auto-reconnect backoff, chuẩn hóa 10 trường (`ingestion/`) |
| Fraud Injector | Weighted credit scheduler | Sinh 4 mẫu gian lận cân bằng tỷ trọng sự kiện (`ingestion/sources/injector.py`) |
| Message Queue | Apache Kafka 4.3 (KRaft, không ZooKeeper) | Tách biệt producer/consumer; 3 broker RF=2 ở chế độ HA/K8s |
| Storage | HDFS 3.4 (Parquet phân vùng `date/hour`) | Kho dữ liệu gốc bất biến, hỗ trợ partition pruning & replay (`batch/hdfs_sink.py`, `batch/replay.py`) |
| Batch Layer | PySpark 4.3 + Spark MLlib (`batch/jobs.py`, `batch/ml.py`, `batch/run.py`) | Thống kê theo giờ, đánh giá Precision/Recall lịch sử, tối ưu ngưỡng bằng F1 và huấn luyện mô hình MLlib (`RandomForest`/`GBT`) |
| Speed Layer | PySpark 4.3 Structured Streaming (`streaming/`) | 5 truy vấn có checkpoint riêng (`amount`, `window`, `relay`, `ml`, `traffic`), watermark 2 phút, tính live TP/FP/FN |
| Serving & UI | Elasticsearch 8.19 + PigData Dashboard + Grafana | 5 index (`alerts`, `metrics`, `realtime_view`, `batch_view`, `thresholds`), UI tối giản (`serving/`) |
| Deployment | Docker Compose (Dev & HA) + Kubernetes K3s/Operators | Triển khai multi-node, CronJob, PodDisruptionBudget (`deploy/k8s/`) |

---

## 3. Các Quyết định Thiết kế Cốt lõi

1. **Schema 10 trường thống nhất (`ingestion/schema.py` & `streaming/schema.py`):** Mọi nguồn đều chuyển về `@dataclass(frozen=True) Event` trước khi vào Kafka; không dùng bất kỳ luật nào phụ thuộc số dư tài khoản (`oldbalance`/`newbalance`) vì dữ liệu live không có số dư.
2. **Định tuyến phân vùng theo miền nghiệp vụ (`partition_key`):**
   - Giao dịch Binance dùng `event_id` → chia tải đều tuyệt đối (`34.1% / 32.5% / 33.4%`) thay vì bị dồn theo 20 mã cặp giao dịch.
   - Các nguồn ví (`blockchain`, `injector`, `paysim`) dùng `sender` → giữ chặt thứ tự theo ví cho các cửa sổ trượt trong Spark.
3. **Dùng chung một bộ luật (`streaming/rules.py`) cho cả Speed và Batch:** Tránh lệch logic giữa hai tầng. Speed Layer tách thành **4 streaming query độc lập** (`amount`, `window`, `relay`, `traffic`) vì cửa sổ trượt cần `outputMode("update")` còn stream-stream self-join (`relay`) bắt buộc `outputMode("append")`.
4. **Chống trùng cảnh báo & giữ nguyên độ trễ thật:** Cảnh báo cửa sổ đặt khóa `sha1(rule | sender | first_event_ms)` nên các cửa sổ trượt chồng lấn của cùng một vụ việc chỉ tạo 1 `alert_id`; `AlertSink` dùng Elasticsearch `update/upsert` với `upsert_only=("detected_at", "latency_ms")` để giữ mốc phát hiện đầu tiên.
5. **Tối ưu ngưỡng theo F1 thay vì cố định `p99.5` (`batch/jobs.py`):** Dữ liệu crypto có phân bố đuôi rất nặng; chấm điểm F1 trên 5 ứng viên `[0.99, 0.995, 0.999, 0.9995, 0.9999]` (chỉ khớp trên dữ liệu sạch `~is_injected`) giúp loại bỏ hàng loạt cảnh báo giả mà vẫn giữ nguyên Recall.

---

## 4. Kết quả Thực nghiệm (Phases 1–7)

### 4.1. Độ ổn định thu thập & Lưu trữ (Phases 1–3)
- **Soak test 13+ giờ:** `1,327,457` sự kiện thật qua Kafka, **0 lỗi schema**, tự phục hồi khi mất kết nối mạng hoặc khởi động lại broker.
- **Tốc độ đỉnh trực tuyến:** `700.5 ev/s` (4,203 sự kiện trong 6 giây qua `scripts/demo_inspect.py`).
- **Kho HDFS Parquet thực tế:** `233,239` sự kiện thuộc `21` tài sản (`BTCUSDT`: 105,867 mẫu; `ETHUSDT`: 45,615 mẫu; `BTC`: 6,678 mẫu...) lưu trữ bền vững theo `date/hour`.

### 4.2. Hiệu quả Tối ưu Ngưỡng F1 (Phase 3 — Luồng Live 15s, 3,854 sự kiện, 19 tài sản)

| Chế độ Ngưỡng | Amount Precision | Overall Precision | Overall Recall | Overall F1 | False Positives |
|---|---:|---:|---:|---:|---:|
| Cố định `p99.5` | 68.8% | 79.2% | 93.5% | 85.8% | 10 |
| **F1-Tuned (`p99–p99.99`)** | **100.0%** | **100.0%** | **93.5%** | **96.7%** | **0** |

*Trên kho HDFS 1 giờ (233,239 sự kiện, 1,301 vụ gian lận), ngưỡng cố định `p99.5` gây 1,156 FP (Precision `56.1%`), trong khi `burst` và `rapid_relay` đạt `100%` Recall và `smurfing` đạt `100%` Precision / `99.0%` Recall.*

### 4.3. Hiệu năng Speed Layer trực tiếp trên Docker Compose (Phase 4 — 40,187 sự kiện @ 104.1 ev/s)

| Luật | Cảnh báo (ES) | TP | FP | Precision | Độ trễ `p50` | Độ trễ `p95` |
|---|---:|---:|---:|---:|---:|---:|
| `burst` | 14 | 14 | 0 | **100.0%** | 7.1s | 30.2s |
| `smurfing` | 21 | 21 | 0 | **100.0%** | 9.3s | 35.2s |
| `relay` | 101 | 95 | 6 | **94.1%** | 12.8s | 46.9s |
| `amount` | 231 | 208 | 23 | **90.0%** | 14.2s | 43.8s |
| **Tổng (`LiveScore`)** | **214 (live)** | **190** | **24** | **88.8%** | **Recall 92.8%** | **F1 90.7%** |

### 4.4. Phát hiện Gian lận lai với Spark MLlib (`batch/ml.py` — Rule-Based vs MLlib vs Hybrid)
- **Kỹ thuật đặc trưng không rò rỉ nhãn (Zero Data Leakage):** Trích xuất **11 đặc trưng hành vi quan sát được** (`log_amount`, `amount_to_threshold_ratio`, `is_trade`, `is_self_transfer`, `sender_tx_count`, `sender_distinct_receivers`, `sender_distinct_times`, `sender_amount_cv` có điều kiện `count >= 2`, `sender_amount_ratio`, `relay_in_ratio`, `relay_gap_s`). **Tuyệt đối không dùng** `source`, `event_id`, `is_injected`, `fraud_pattern`, hay `incident_key`.
- **Chống rò rỉ giữa train/test & mất cân bằng lớp:** Chia 80/20 theo `incident_key` (mọi giao dịch của 1 vụ việc nằm trọn ở tập train hoặc tập test) và gắn trọng số lớp nghịch đảo `class_weight` cho nhãn hiếm (~3.5%).
- **Kết quả thực nghiệm trên 25,002 sự kiện (4,987 sự kiện holdout · 47 vụ gian lận gồm cả các biến thể cận biên lách ngưỡng cứng — `docs/benchmarks/ml_results.json`):**

| Bộ phát hiện | Precision | Incident Recall | F1 Score | AUC-ROC | AUC-PR |
|---|---:|---:|---:|---:|---:|
| **Rule-Based (4 luật cứng)** | **98.1%** (`1 FP`) | 89.4% (`42/47`) | 93.5% | — | — |
| **Spark MLlib `RandomForest` (chọn xuất HDFS)** | 92.0% (`12 FP`) | **100.0%** (`47/47`) | **95.8%** | **99.95%** | **98.1%** |
| **Spark MLlib `GBTClassifier`** | 92.0% (`12 FP`) | **100.0%** (`47/47`) | **95.8%** | **99.96%** | 96.2% |
| **Hybrid (Rule OR MLlib)** | — | **100.0%** (`47/47`) | — | — | — |

*Top đặc trưng quan trọng nhất của `RandomForest`: `is_self_transfer` (`28.5%`), `amount_to_threshold_ratio` (`27.5%`), `sender_amount_cv` (`14.6%`), `sender_distinct_receivers` (`10.6%`), `log_amount` (`8.7%`), `sender_distinct_times` (`4.1%`). Batch Layer tự xuất `PipelineModel` thắng cuộc xuống HDFS (`/pigdata/models/fraud_ml`) và Speed Layer tự nạp lại mỗi 15 phút (`ModelCache`) chạy song song ở Query thứ 5 (`ml`).*

![Rule-Based vs Spark MLlib Comparison](charts/ml_comparison.png)

### 4.5. Giao diện Serving & Impeccable Critique (Phase 5)
- Dashboard tự xây dựng ([serving/dashboard.py](file:///Users/iamqazolp/Documents/Projects/pigdata/serving/dashboard.py)) và Grafana auto-provisioned ([deploy/grafana/](file:///Users/iamqazolp/Documents/Projects/pigdata/deploy/grafana/dashboards/pigdata.json)) đọc trực tiếp 5 index Elasticsearch.
- Kết quả kiểm định giao diện bằng `impeccable detect`: **0 anti-patterns, 0 advisories** ở cả desktop (`1440×900`) và mobile (`390×844`), **0px horizontal overflow** (chi tiết tại [docs/IMPECCABLE_CRITIQUE.md](file:///Users/iamqazolp/Documents/Projects/pigdata/docs/IMPECCABLE_CRITIQUE.md)).

![PigData Fraud Monitor Dashboard](charts/dashboard_desktop.png)

### 4.6. Khả năng Mở rộng & Chịu lỗi (Phase 7 — Thực đo từ `scripts/benchmark_phase7.py`)

**Mở rộng song song (40,000 sự kiện — 172 cảnh báo nhất quán ở mọi cấu hình):**

| Cấu hình Spark | Thời gian xử lý | Thông lượng (TPS) | Tăng tốc (Speedup) |
|---|---:|---:|---:|
| 1 core · 3 partitions | 4.013 s | 9,967 ev/s | 1.00× |
| 2 cores · 3 partitions | 2.558 s | 15,640 ev/s | 1.57× |
| 4 cores · 6 partitions | 1.944 s | 20,576 ev/s | 2.06× |
| **6 cores · 6 partitions** | **1.483 s** | **26,980 ev/s** | **2.71×** |

**Tăng tải phát lại (4 cores · 6 partitions, từ 1× đến 8×):**

| Mức tải | Tổng sự kiện | Cảnh báo khớp | Thời gian | Thông lượng hiệu dụng |
|---|---:|---:|---:|---:|
| 1× | 10,000 | 49 | 2.009 s | 4,978 ev/s |
| 2× | 20,000 | 98 | 1.709 s | 11,702 ev/s |
| 4× | 40,000 | 196 | 2.456 s | 16,285 ev/s |
| 8× | 80,000 | 392 | 2.489 s | 32,135 ev/s |

![Scalability Benchmarks](charts/scalability_spark.png)

**Thử nghiệm Chịu lỗi Checkpoint Crash-Recovery:**
- Bơm 4,000 sự kiện đầu → **dừng đột ngột SparkSession giữa luồng** → 8,000 sự kiện tiếp theo đổ vào khi hệ thống tắt → khởi động lại SparkSession mới trên cùng thư mục checkpoint.
- **Kết quả:** `Events In = 12,000`, `Events Out = 12,000` (`unique = 12,000`), **`Lost = 0`**, **`Duplicates = 0`**, thời gian phục hồi **`2.47s`**, khớp tuyệt đối **`21 / 21`** cảnh báo so với chạy không gián đoạn.
- Kịch bản chịu lỗi trực tiếp cấp cụm (tắt `spark-worker` và tắt `kafka-broker` với `RF=2, min.insync.replicas=2`) được tự động hóa trong [scripts/chaos_test.py](file:///Users/iamqazolp/Documents/Projects/pigdata/scripts/chaos_test.py), [docker-compose.ha.yml](file:///Users/iamqazolp/Documents/Projects/pigdata/docker-compose.ha.yml) và [deploy/k8s/](file:///Users/iamqazolp/Documents/Projects/pigdata/deploy/k8s/README.md).

![Fault Tolerance Recovery](charts/fault_tolerance.png)

---

## 5. Giới hạn của Hệ thống (Limitations)

1. **Không có số dư tài khoản:** Luồng công khai Binance/Bitcoin không cung cấp số dư trước/sau giao dịch nên không áp dụng được các luật kiểm tra cạn ví kiểu PaySim/ngân hàng.
2. **Tỷ lệ ~2% gian lận là tổng hợp để đánh giá:** Ngoài thực tế tỷ lệ gian lận thấp hơn rất nhiều (<0.1%); nhãn `is_injected` chỉ dùng để đo Precision/Recall/F1, tuyệt đối không đưa vào điều kiện phát hiện của 4 luật.
3. **Phạm vi dữ liệu công khai:** Hệ thống xử lý sự kiện khớp lệnh sàn giao dịch và giao dịch on-chain công khai, không đại diện cho giao dịch thẻ tín dụng hay nội bộ ngân hàng.
4. **Cân bằng tài nguyên cục bộ:** Chạy đồng thời toàn cụm trên máy cá nhân 6 GB RAM cần giới hạn heap Kafka/ES/Spark và chu kỳ trigger 10 giây (độ trễ `p50` 7–14s); trên cụm K3s nhiều node có thể rút trigger xuống 2–5 giây.
5. **Trạng thái `LiveScore` nằm trên bộ nhớ Driver:** Nếu job Speed Layer khởi động lại, chỉ số đếm lũy kế `LiveScore` khởi tạo lại từ đầu (trong khi cảnh báo & offset Kafka được bảo toàn nhờ HDFS checkpoint, còn số liệu lịch sử chính xác do Batch Layer tính lại từ kho HDFS).
