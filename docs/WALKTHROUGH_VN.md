# Walkthrough Chi tiết Toàn bộ Pipeline PigData (Bản Chống Sấy — IT4931)

Tài liệu này đi **từ đầu tới cuối từng dòng dữ liệu và từng file mã nguồn** trong đồ án **PigData** (Phases 0–8), giải thích rõ **cái gì chạy ở đâu, tại sao lại thiết kế như vậy, cơ chế bên dưới của Kafka/Spark/HDFS/Elasticsearch/Kubernetes hoạt động thế nào**, và đi kèm **25 câu hỏi "sấy" kinh điển** từ giảng viên cùng cách trả lời chắc chắn nhất.

---

## Phần 1. Bản đồ 30 giây của toàn bộ hệ thống

Trước khi đi vào chi tiết, hãy nhớ đúng **6 chặng** mà một giao dịch đi qua:

```mermaid
flowchart LR
    S1["Chặng 1: Ingestion\ningestion/sources/*.py\ningestion/schema.py"] --> S2["Chặng 2: Kafka KRaft\ningestion/producer.py\ntopic: transactions"]
    S2 --> S3["Chặng 3: Decode & Enrich\nstreaming/schema.py"]
    S3 --> S4["Chặng 4: Storage & Batch\nbatch/hdfs_sink.py\nbatch/jobs.py · run.py · replay.py"]
    S3 --> S5["Chặng 5: Speed Layer\nstreaming/rules.py\nstreaming/metrics.py · job.py"]
    S4 --> S6["Chặng 6: Serving & UI\nserving/es.py · dashboard.py\nGrafana · deploy/k8s/"]
    S5 --> S6
    S6 -. "Reload ngưỡng mỗi 5 phút" .-> S5
```

### Bảng tra nhanh: Hỏi tới thành phần nào → mở đúng file đó

| Thành phần | File chính | Vai trò trong 1 câu |
|---|---|---|
| Schema chuẩn (Python) | `ingestion/schema.py` | Định nghĩa `@dataclass(frozen=True) Event` 10 trường + validate đầu vào |
| Kết nối WebSocket bền | `ingestion/sources/ws.py` | Tự kết nối lại (exponential backoff 1s→30s), xoay mirror, nạp CA macOS |
| 4 nguồn dữ liệu | `ingestion/sources/{binance,blockchain,injector,paysim}.py` | Parse JSON/CSV thô thành `list[Event]` |
| Kafka Producer | `ingestion/producer.py` | Tạo topic, định tuyến `partition_key()`, gửi idempotent |
| Schema & Enrich (Spark) | `streaming/schema.py` | Parse JSON từ Kafka, tạo `event_time`, `date/hour`, `asset`, `incident_key` |
| 4 luật phát hiện (dùng chung) | `streaming/rules.py` | `amount_alerts`, `window_alerts` (`burst`+`smurfing`), `relay_alerts` |
| Chấm điểm trực tuyến | `streaming/metrics.py` | `LiveScore` tính TP/FP/FN, alert-level Precision, incident-level Recall |
| Speed Layer Entrypoint | `streaming/job.py` | Chạy 4 streaming query song song có checkpoint + `ThresholdCache` + `AlertSink` |
| Lưu trữ HDFS Parquet | `batch/hdfs_sink.py` | Ghi toàn bộ luồng Kafka xuống HDFS dạng Parquet theo `date/hour` (UTC) |
| Phát lại dữ liệu HDFS | `batch/replay.py` | Đẩy lát cắt HDFS ngược về Kafka (`--shift-to-now`, `--multiplier`) |
| Phân tích Batch & Tuning | `batch/jobs.py`, `batch/run.py` | Tính volume theo giờ, chấm P/R lịch sử, tối ưu ngưỡng bằng F1 |
| Elasticsearch & Dashboard | `serving/es.py`, `serving/dashboard.py`, `serving/static/` | 5 index ES + Web UI tối giản (0 lỗi `impeccable`) + Grafana |
| Hạ tầng & Kiểm thử | `docker-compose*.yml`, `deploy/k8s/`, `scripts/benchmark_phase7.py`, `scripts/chaos_test.py` | Docker dev/HA, Kubernetes K3s/Operators, đo mở rộng & chịu lỗi |

---

## Phần 2. Truy vết vòng đời 1 sự kiện (End-to-End Trace)

Hãy lấy một ví dụ thật — giả sử một chuỗi tấn công **`burst`** (hoặc một lệnh khớp **Binance `BTCUSDT`**) xuất hiện — và theo sát từng bước xử lý:

### Chặng 1 · Thu thập & Chuẩn hóa (`ingestion/`)

1. **Tầng WebSocket chịu lỗi (`ingestion/sources/ws.py`):**
   - Hàm `messages(urls, subscribe)` mở kết nối bất đồng bộ (`websockets.connect`) với `ping_interval=20`, `open_timeout=10`.
   - Nếu sàn ngắt kết nối hoặc mạng chập chờn: bắt ngoại lệ `(OSError, TimeoutError, WebSocketException)`, tăng `attempt += 1`, **xoay vòng URL dự phòng** (`urls[attempt % len(urls)]` — Binance có 2 mirror `stream.binance.com:9443` và `data-stream.binance.vision`), ngủ theo **exponential backoff** `1s → 2s → 4s → 8s → 16s → tối đa 30s`, và reset về `1s` ngay khi kết nối thành công.
   - Trên macOS (Python cài từ python.org thường rỗng chứng chỉ gốc), `_ssl_context()` tự nạp `/etc/ssl/cert.pem`.

2. **4 Parser thuần (Pure Functions — tách biệt hoàn toàn I/O và logic parse để dễ unit test):**
   - **Binance (`binance.py:parse`):** Đăng ký 20 cặp USDT (`DEFAULT_SYMBOLS`) trên luồng `@trade`. Tính giá trị lệnh `amount = float(p) * float(q)` (đơn vị USDT). Vì luồng công khai ẩn ID người dùng, gán `sender = receiver = symbol` (ví dụ `BTCUSDT`), `price = float(p)`, `type = "trade_sell"` nếu `m == True` (buyer là maker → taker là người bán) ngược lại `"trade_buy"`.
   - **Blockchain (`blockchain.py:parse`):** Gửi `{"op": "unconfirmed_sub"}` nhận giao dịch Bitcoin chưa xác nhận (`op == "utx"`). Lấy địa chỉ ví đầu vào đầu tiên làm `sender`. **Quan trọng (fan-out):** Một giao dịch UTXO có nhiều đầu ra (`tx["out"]`) → mỗi đầu ra có địa chỉ `addr` tạo thành **1 `Event` riêng** với `event_id = blockchain:<hash>:<n>`, đổi satoshi sang BTC (`value / 1e8`), `price = None`, `type = "transfer"`. Đầu ra không có địa chỉ (`OP_RETURN`) bị bỏ qua.
   - **Fraud Injector (`injector.py`):**
     - **Tại sao không random đều 4 mẫu?** Vì 1 vụ `burst` phát ~20 sự kiện, `smurfing` ~10 sự kiện, `rapid_relay` ~5 sự kiện, còn `large_amount` chỉ 1 sự kiện! Nếu chọn xác suất đều 25% cho mỗi vụ thì `burst` sẽ áp đảo >55% tổng số sự kiện gian lận.
     - **Giải pháp (`PatternSpec.incident_weight`):** Đặt trọng số chọn vụ việc = `event_share / avg_events`, dùng bộ lập lịch cộng dồn tín chỉ (deficit/credit round-robin trong `injector.stream`) để **tỷ lệ số sự kiện** đạt chính xác mục tiêu: `burst 35%`, `large_amount 25%`, `smurfing 25%`, `rapid_relay 15%`.
     - **4 kịch bản cụ thể:**
       - `large_amount`: 50% chuyển 25–150 BTC giữa 2 ví ngẫu nhiên; 50% khớp lệnh 75,000–250,000 USDT trên 1 trong 20 cặp Binance.
       - `burst`: 1 ví gửi 15–25 giao dịch (`0.05–0.8 BTC`) tới các ví khác nhau, giãn cách `50–300 ms` (tổng 1–6 giây).
       - `smurfing`: 1 ví gửi 8–12 giao dịch tới các ví khác nhau **tại cùng 1 millisecond** với số tiền gần bằng nhau (`0.08–0.095 BTC`, hệ số biến thiên CV rất nhỏ ~0.05).
       - `rapid_relay`: chuỗi 4–6 chặng `W0 → W1 → W2 → ... → Wn`, mỗi chặng cách nhau `200–800 ms`, số tiền chặng sau giữ lại `98.5%–99.5%` chặng trước (giả lập phí mạng).
     - Mọi sự kiện tiêm đều gắn `is_injected = True`, `fraud_pattern = <tên mẫu>`, và `event_id = injector:<pattern>:<incident_id_hex>:<seq>`.
   - **PaySim Replay (`paysim.py:replay`):** Nguồn CSV dự phòng khi mất mạng. Chuyển `step` (giờ) thành `start_ms + step * 3_600_000`, `isFraud == "1"` thành `is_injected = True`, kiểm soát tốc độ `--rate` bằng `time.monotonic()` tránh trôi thời gian.

3. **Kiểm tra hợp lệ (`ingestion/schema.py:Event`):**
   - `@dataclass(frozen=True)` bất biến, `__post_init__` kiểm tra `source` thuộc 4 nguồn hợp lệ, `timestamp` phải là số nguyên millisecond (chặn cả `bool` vì trong Python `isinstance(True, int)` là `True`!), `event_id/sender/receiver` không được rỗng.
   - `to_json()` chuyển thành bytes JSON không khoảng trắng (tiết kiệm băng thông Kafka).

---

### Chặng 2 · Message Queue — Apache Kafka 4.3 KRaft (`ingestion/producer.py`)

1. **Khởi tạo topic (`ensure_topic`):**
   - Kiểm tra `await admin.list_topics()` trước; nếu chưa có `transactions` mới tạo với `KAFKA_PARTITIONS` (3 ở Dev, 6 ở HA/K8s) và `KAFKA_REPLICATION_FACTOR` (1 ở Dev, 2 ở HA/K8s). Nếu nhiều producer khởi động cùng lúc và gặp `TopicAlreadyExistsError` thì bỏ qua an toàn (race-condition safe).
2. **Producer tin cậy (`EventProducer`):**
   - Bật `enable_idempotence=True`: Kafka cấp Producer ID + Sequence Number cho mỗi partition, nên khi mạng lag và producer gửi lại (retry), broker tự khử trùng, không ghi 2 lần.
   - `linger_ms=20`: gom tin trong 20ms thành 1 batch gửi đi giảm số lần gọi mạng.
3. **Định tuyến Partition Key (`partition_key` — RẤT HAY BỊ HỎI!):**
   ```python
   def partition_key(event: Event) -> bytes:
       return (event.event_id if event.source == "binance" else event.sender).encode()
   ```
   - **Tại sao tách làm 2 nhánh?**
     - Kafka băm `murmur2(key) % num_partitions` để chọn partition.
     - Với `binance`, trường `sender` là tên cặp giao dịch (chỉ có 20 chuỗi, riêng `BTCUSDT` và `ETHUSDT` đã chiếm ~57% lượng giao dịch). Dùng `event_id` (duy nhất mỗi lệnh) giúp rải đều tải **~33.3%** lên cả 3 partition (hoặc ~16.7% lên 6 partition), để mọi Spark executor làm việc đều nhau.
     - Với `blockchain`, `injector`, `paysim`, các luật cửa sổ trượt (`burst`, `smurfing`) gom theo ví `sender` → băm theo `sender` bảo đảm **mọi sự kiện của cùng 1 ví vào đúng 1 partition theo đúng thứ tự thời gian**.
4. **Tại sao dùng Kafka KRaft mà không có ZooKeeper?**
   - Từ Apache Kafka 4.0+, ZooKeeper bị loại bỏ hoàn toàn. Chế độ **KRaft** dùng giao thức đồng thuận **Raft** tích hợp sẵn giữa các controller (`KAFKA_CONTROLLER_QUORUM_VOTERS`), giúp cụm ít thành phần hơn, bầu leader nhanh hơn khi 1 broker chết.

---

### Chặng 3 · Giải mã & Làm giàu trong Spark (`streaming/schema.py`)

Cả **HDFS Sink** và **Speed Layer** đều dùng chung hàm đọc và giải mã ở `streaming/schema.py`:

1. `read_kafka()`: dùng connector `spark-sql-kafka-0-10_2.13:4.3.0`. Bật `failOnDataLoss="false"` (nếu Kafka xóa log cũ theo retention thì job không crash) và `maxOffsetsPerTrigger` (giới hạn số bản ghi tối đa mỗi micro-batch, tránh OOM khi bật lại sau thời gian nghỉ).
2. `decode()`:
   - Chuyển cột `value` (binary) thành string rồi `F.from_json(..., EVENT_SCHEMA)`.
   - Loại bỏ mọi tin rác/lỗi JSON (`where(event_id.isNotNull() & timestamp.isNotNull())`).
   - `with_event_time()`: dùng `F.timestamp_millis(F.col("timestamp"))` để chuyển epoch ms sang `TimestampType` an toàn dưới Spark 4 ANSI mode.
3. `partition_columns()`: rút `date` (`yyyy-MM-dd`) và `hour` (`0..23`) theo múi giờ **UTC** từ **`event_time`** (thời điểm giao dịch xảy ra, không phải thời điểm máy chủ nhận được).
4. `enrich()`: thêm 2 cột tính toán:
   - **`asset`**: `price != null` → `sender` (ví dụ `BTCUSDT`); `source == "paysim"` → `"PAYSIM"`; còn lại → `"BTC"`. Dùng để ghép đúng ngưỡng tiền cho từng loại tài sản.
   - **`incident_key`**: nếu `is_injected == True` và `source == "injector"`, trích tiền tố `injector:<pattern>:<incident_id>` bằng regex `^(injector:[^:]+:[^:]+)` (bỏ số thứ tự `:0, :1...` ở cuối); nếu PaySim fraud thì lấy chính `event_id`; dữ liệu sạch là `null`. **Chỉ dùng để tính Recall, tuyệt đối không xuất hiện trong `where`/`join` của bất kỳ luật nào.**

---

### Chặng 4 · Storage & Batch Layer (`batch/`)

#### 4.1. Lưu trữ bất biến xuống HDFS (`batch/hdfs_sink.py`)
- Là một job **Spark Structured Streaming** đọc Kafka từ `earliest`, giữ thêm metadata Kafka (`kafka_partition`, `kafka_offset`, `kafka_time`), ghi xuống `hdfs://namenode:8020/pigdata/events` định dạng **Parquet** (nén cột, đọc cực nhanh), phân vùng `partitionBy("date", "hour")`.
- Có `checkpointLocation` riêng (`hdfs://namenode:8020/pigdata/checkpoints/hdfs_sink`), trigger mỗi `30 seconds`, tối đa `200,000` offsets/batch.
- **Tại sao chọn Parquet + phân vùng `date/hour`?**
  - Parquet lưu theo cột → khi job Batch chỉ cần 3 cột (`asset`, `amount`, `is_injected`) để tính ngưỡng, Spark không cần đọc 7 cột còn lại (column pruning).
  - Phân vùng `date=2026-11-13/hour=2` → khi `load_events(since, until)` lọc `date >= utc_date(since) & date <= utc_date(until)`, Spark bỏ qua toàn bộ thư mục ngày cũ (partition pruning).

#### 4.2. Phát lại dữ liệu (`batch/replay.py`)
- Đọc lát cắt thời gian `[since, until)` từ HDFS Parquet.
- `--multiplier N`: `crossJoin(broadcast(range(N)))` để nhân tải lên `N×` với `event_id` duy nhất (`-x0`, `-x1`...).
- `--shift-to-now`: cộng bù `run_ms - max_timestamp` vào mọi sự kiện để sự kiện cũ trở thành sự kiện "hiện tại" (nếu không tịnh tiến, watermark 2 phút của Speed Layer sẽ loại bỏ hết vì tưởng là dữ liệu quá cũ!), đồng thời thêm hậu tố `#replay-<run>` vào `event_id`.
- Sắp xếp theo `timestamp` trong từng partition rồi ghi lại Kafka bằng **đúng logic `partition_key`**.

#### 4.3. Job Batch chạy định kỳ mỗi giờ (`batch/jobs.py` + `batch/run.py`)
Mỗi lượt chạy (`--hours 24 --every 3600` trên Docker, hoặc `CronJob "0 * * * *"` trên K8s) làm 4 việc:
1. **`hourly_volume(events)`:** Nhóm theo giờ và `source` → tính `events`, `volume`, `injected`, `approx_count_distinct("sender")` → đẩy vào ES `batch_view` với `doc_id = hourly_volume:<hour>:<source>` (ghi đè sạch, không trùng khi chạy lại).
2. **`fit_thresholds(events)` — Tối ưu ngưỡng bằng F1:**
   - **Bước A:** Lọc **chỉ giao dịch sạch** `events.where(~F.col("is_injected"))` để dữ liệu gian lận không kéo ngưỡng lên cao!
   - **Bước B:** Nhóm theo `asset`, tính 5 phân vị ứng viên `QUANTILES = (0.99, 0.995, 0.999, 0.9995, 0.9999)` bằng `percentile_approx("amount", ..., 10000)`. Bỏ các asset chưa đủ `min_samples = 200` mẫu.
   - **Bước C:** Broadcast-join 5 ứng viên này với toàn bộ `events` (cả sạch lẫn gian lận) → tính `tp` (`amount > threshold & fraud_pattern == "large_amount"`), `fp` (`amount > threshold & ~is_injected`), `fn` (`amount <= threshold & fraud_pattern == "large_amount"`).
   - **Bước D:** Chọn ứng viên có **`F1 = 2*tp / (2*tp + fp + fn)` cao nhất** cho từng `asset` (nếu F1 bằng nhau, ưu tiên chỉ số `i` cao hơn → ngưỡng cao hơn → ít cảnh báo giả nhất).
   - **Bước E:** Đẩy lên ES index `thresholds` (ghi đè theo `_id = asset`) và lưu lịch sử dạng append Parquet xuống `/pigdata/thresholds`.
3. **`all_alerts(events, thresholds)`:** Chạy lại đúng 4 luật của `streaming/rules.py` trên toàn bộ cửa sổ lịch sử (có `dropDuplicates(["alert_id"])`).
4. **`evaluate(events, alerts, hours)`:** Tính `Precision`, `Recall`, `F1`, `alerts_per_hour` cho từng luật (`amount`, `burst`, `smurfing`, `relay`, `all`) và `detection_rate` cho từng kịch bản gian lận → đẩy vào ES `batch_view`.

---

### Chặng 5 · Speed Layer — Spark Structured Streaming (`streaming/`)

#### 5.1. Tại sao dùng 4 luật Rule-Based mà KHÔNG có luật số dư & KHÔNG có bước huấn luyện ML riêng?
- **Không có luật số dư:** Dữ liệu thực từ Binance và Bitcoin mempool **không có số dư tài khoản** (`oldbalanceOrg`, `newbalanceOrig`), nên các luật kiểu PaySim (rút cạn 100% số dư) là bất khả thi trên dữ liệu live.
- **Phát hiện gian lận = chính 4 luật trong `streaming/rules.py`:** Không cần chờ bước ML mới có Precision/Recall; mỗi cảnh báo do luật bắn ra là một dự đoán dương tính (`Positive`), đem so trực tiếp với nhãn `is_injected` của Fraud Injector để tính `TP / FP / FN → Precision / Recall / F1`.

#### 5.2. Chi tiết kỹ thuật 4 luật (`streaming/rules.py`)

| Luật | Điều kiện toán học | Chế độ Output & Watermark | Chống nhiễu & Chống trùng |
|---|---|---|---|
| `amount` | `amount > threshold(asset)` (nạp từ ES, mặc định `50k USDT` / `20 BTC` / `1M PAYSIM`) | `append` (stateless, broadcast join) | `alert_id = sha1("amount\|" + event_id)` |
| `burst` | `type == "transfer"`, cửa sổ trượt `5m / 1m`, `n_events >= 15` **VÀ** `n_times >= 5` | `update`, watermark `2 minutes` | `n_times >= 5` loại giao dịch sàn 30 output ở cùng 1 giây; `alert_id = sha1("burst\|" + sender + "\|" + first_event_ms)` gộp 5 cửa sổ chồng lấn thành 1 cảnh báo |
| `smurfing` | `type == "transfer"`, cửa sổ trượt `5m / 1m`, `n_receivers >= 8` **VÀ** `std/avg <= 0.10` | `update`, watermark `2 minutes` | `when(avg_amount > 0)` chống chia 0 (dust 0 BTC); khóa `sender + first_event_ms` |
| `relay` | Tự nối `a.join(b)` trên `type == "transfer"` & `sender != receiver`: `a_receiver == b_sender`, `a_event_id != b_event_id`, `0 <= b_time - a_time <= 60s`, `0.95*a_amt <= b_amt <= a_amt`, `b_receiver != a_sender` | `append`, watermark `2 minutes` cả 2 vế | `sender != receiver` lọc 37% tiền thừa Bitcoin; `b_receiver != a_sender` lọc giao dịch ping-pong; `alert_id = sha1("relay\|" + a_id + "\|" + b_id)` |

#### 5.3. Tại sao `streaming/job.py` tách thành 4 Streaming Queries song song?
Trong Spark Structured Streaming:
1. Cửa sổ trượt tổng hợp (`window_alerts`) cần **`outputMode("update")`** để phát cảnh báo **ngay lập tức** ngay khi ví vượt ngưỡng (nếu dùng `append` mode, Spark phải chờ hết cửa sổ 5 phút + watermark 2 phút = **7 phút** mới xuất cảnh báo → quá chậm!).
2. Phép nối luồng-với-luồng (`relay_alerts`) lại **bắt buộc dùng `outputMode("append")`** (Spark không hỗ trợ `update` mode cho stream-stream join).
3. `amount_alerts` cần gọi `thresholds.current()` bên trong `foreachBatch` để nạp bảng ngưỡng mới từ ES mỗi 5 phút (`ThresholdCache`) mà không phải restart query!
4. `traffic_batch` tổng hợp lưu lượng theo nguồn (`realtime_view`) và chấm điểm `LiveScore` (`metrics`).
5. **Lợi ích phụ cực lớn:** Mỗi query có thư mục checkpoint riêng (`/pigdata/checkpoints/speed/{amount,window,relay,traffic}`), tách bạch trạng thái và dễ giám sát độ trễ từng luật.

#### 5.4. Watermark 2 phút hoạt động thế nào?
- Spark theo dõi `max_event_time` đã thấy trên luồng. Mốc watermark là `W = max_event_time - 2 phút`.
- Bất kỳ sự kiện trễ nào có `event_time < W` sẽ bị bỏ qua.
- Quan trọng hơn: Spark dựa vào `W` để **dọn bộ nhớ State Store**! Với `window_alerts`, mọi cửa sổ kết thúc trước `W` bị xóa khỏi RAM; với `relay_alerts`, mọi bản ghi `a` hoặc `b` cũ hơn `W - 60s` không thể khớp thêm cặp mới nào nữa nên được giải phóng — nhờ đó Speed Layer chạy bền hàng tuần **không bị rò rỉ bộ nhớ (OOM)**.

#### 5.5. Chống trùng cảnh báo & Giữ nguyên độ trễ (`AlertSink` + `LiveScore`)
- **`AlertSink.write`:** Ghi vào ES bằng thao tác `update` với `upsert` và `upsert_only=("detected_at", "latency_ms")`:
  - Lần đầu tiên `alert_id` xuất hiện → ES chèn đủ cả `detected_at` và `latency_ms = detected_at - last_event_ms`.
  - Lần sau cửa sổ trượt cập nhật thêm sự kiện vào cùng `alert_id` → ES chỉ cập nhật `n_events`, `amount_total`... còn **`detected_at` và `latency_ms` được giữ nguyên từ lần phát hiện đầu tiên!**
- **`LiveScore` (`streaming/metrics.py`):**
  - Thread-safe bằng `threading.Lock()` (vì 4 query chạy trên 4 thread khác nhau trong driver!).
  - **Precision (theo cảnh báo):** `tp / (tp + fp)`, trong đó 1 cảnh báo là TP khi `n_injected > 0` và `n_injected * 2 >= n_events` (ít nhất 50% sự kiện trong cảnh báo là gian lận).
  - **Recall (theo vụ việc — incident-level):** `len(self._incidents & self._detected) / len(self._incidents)`. Dù cảnh báo đến trước `traffic_batch` vài giây, phép giao hai tập hợp vẫn tính đúng không lệch thứ tự!

---

### Chặng 6 · Serving, Dashboard, Kubernetes & Benchmarks (`serving/`, `deploy/k8s/`, `scripts/`)

1. **Elasticsearch (`serving/es.py`):** 5 index có explicit mapping (ngày kiểu `epoch_millis||strict_date_optional_time`, chuỗi định danh kiểu `keyword` để chạy term aggregation không bị tách từ):
   - `alerts`: từng cảnh báo chi tiết
   - `metrics`: snapshot `LiveScore` + TPS mỗi micro-batch
   - `realtime_view`: tổng hợp theo micro-batch và từng `source`
   - `batch_view`: `hourly_volume`, `rule_eval`, `pattern_rate`
   - `thresholds`: ngưỡng F1-tuned mới nhất của từng `asset`
   - Client viết thuần `urllib` (stdlib) kèm retry exponential backoff `1s → 2s → 4s → 8s → 16s` khi ES bận hoặc restart.
2. **Dashboard UI (`serving/dashboard.py` + `serving/static/`) & Grafana (`deploy/grafana/`):**
   - API `/api/overview` thực thi đúng 5 truy vấn/aggregation ES (`by_rule`, `top_entities`, `p50_latency`, `by_source`, `thresholds`).
   - Giao diện tự xây dựng cực kỳ sạch, ít chữ, dùng font `IBM Plex Sans` + `IBM Plex Mono`, 1 màu nhấn deep teal `#0f766e`, vượt qua `impeccable detect` với **0 anti-patterns và 0 advisories** ở cả desktop và mobile.
   - Kèm sẵn Grafana auto-provisioned ở cổng `:3001` để đáp ứng chuẩn công cụ giám sát công nghiệp.
3. **Kubernetes (`deploy/k8s/`):**
   - `deploy/k8s/base/`: Kustomize chạy ngay trên K3s/Minikube đa node gồm Kafka StatefulSet **3 broker (`RF=2, min.insync.replicas=2, 6 partitions`)**, HDFS 1 NameNode + 2 DataNodes, Spark Master + 2 Workers (`PodDisruptionBudget minAvailable: 1`, `podAntiAffinity`), ES, Dashboard, Grafana, 3 producer `Deployment`, `hdfs-sink` & `speed-layer` `Deployment`, và `batch-layer` chạy theo `CronJob` (`0 * * * *`, `concurrencyPolicy: Forbid`).
   - `deploy/k8s/operators/`: Manifest CRD chuẩn cho **Strimzi**, **Spark Operator** (`SparkApplication` / `ScheduledSparkApplication`) và **ECK** (`Elasticsearch` / `Kibana`).
4. **Mở rộng & Chịu lỗi (Phase 7):**
   - `scripts/benchmark_phase7.py` chứng minh thực tế trên PySpark:
     - Scale `1 core/3p → 6 cores/6p` trên 40k sự kiện: thông lượng tăng từ **`9,967 → 26,980 ev/s` (`2.71×`)**, kết quả cảnh báo giống hệt (`172`).
     - Scale tải phát lại `1× (10k) → 8× (80k)`: thông lượng đạt **`32,135 ev/s`**, cảnh báo tăng tuyến tính chuẩn xác (`49 → 98 → 196 → 392`).
     - Crash-recovery giữa chừng (dừng Spark sau 4,000 sự kiện, 8,000 sự kiện đến trong lúc tắt, bật lại Spark trên cùng checkpoint): **`12,000 in == 12,000 out`**, **`0 lost`**, **`0 duplicate`**, phục hồi trong **`2.47s`**, khớp **`21/21` cảnh báo**.
   - `scripts/chaos_test.py` + `docker-compose.ha.yml` cho phép kill trực tiếp container/pod `spark-worker` hoặc `kafka-broker` giữa luồng và xác minh tự phục hồi.

---

## Phần 3. Ngân hàng 25 Câu hỏi "Chống Sấy" từ GVHD & Hội đồng

### Nhóm A — Bài toán, Dữ liệu & Mô hình Tổng thể

**1. Tại sao dùng Kiến trúc Lambda mà không dùng Kappa (chỉ có Streaming)?**
> **Trả lời:** Trong bài toán gian lận tài chính, **Speed Layer** cần độ trễ thấp (vài giây) nên chỉ giữ state trong cửa sổ ngắn (5 phút) và dùng ngưỡng hiện có. Nhưng muốn tính lại ngưỡng tối ưu (phân vị `p99–p99.99` theo F1) trên toàn bộ lịch sử 24 giờ, hoặc sửa luật rồi chạy đánh giá lại dữ liệu cũ, ta cần một kho lưu trữ bất biến giá rẻ (**HDFS Parquet**) và **Batch Layer** đọc lại hàng trăm nghìn đến hàng triệu bản ghi. Lambda kết hợp được ưu điểm của cả hai tầng, và chúng em dùng chung 1 file code `streaming/rules.py` nên khắc phục được nhược điểm "bảo trì 2 bộ code khác nhau" của Lambda truyền thống.

**2. Sao lại có Precision / Recall / F1 khi nhóm chưa huấn luyện mô hình Machine Learning?**
> **Trả lời:** Trong đồ án này, hệ thống phát hiện gian lận là **rule-based theo thời gian thực** (4 luật trong `streaming/rules.py`), không có bước ML riêng. Chính các cảnh báo do 4 luật phát ra là kết quả dự đoán (`Positive`), còn cờ `is_injected` của Fraud Injector là nhãn chuẩn (`Ground Truth`). So sánh hai bên cho ra đúng `TP / FP / FN → Precision / Recall / F1` ở cả Speed Layer và Batch Layer.

**3. Có bị "gian lận" (data leakage) khi dùng `is_injected` trong hệ thống không?**
> **Trả lời:** Tuyệt đối không ạ. Trong `streaming/rules.py`, cả 4 luật chỉ lọc/tính toán trên các trường quan sát được (`amount`, `timestamp`, `sender`, `receiver`, `type`, `price`), hoàn toàn không đụng tới `is_injected` hay `fraud_pattern`. Ở `batch/jobs.py`, `fit_thresholds()` dùng `~is_injected` đóng vai trò **dữ liệu lịch sử đã xác minh là giao dịch hợp lệ** (tương đương danh sách case đã kiểm toán trong thực tế ngân hàng) để hiệu chỉnh ngưỡng.

**4. Tỷ lệ 2% gian lận có quá cao so với thực tế không?**
> **Trả lời:** Đúng là cao hơn thực tế (<0.1%), và nhóm đã nêu rõ trong mục Giới hạn (Limitations). Nếu để 0.01% ở tốc độ demo ~100–200 ev/s, phải chờ hàng chục phút mới thấy 1 vụ gian lận để đánh giá Recall. Mức ~2% đủ thấp để không làm méo tải hệ thống, nhưng đủ dày để trong 5–10 phút có hàng trăm vụ gian lận kiểm chứng độ chính xác.

**5. Tại sao không dùng luật kiểm tra số dư tài khoản như bài toán PaySim?**
> **Trả lời:** Vì nguồn dữ liệu thực trực tuyến (Binance `@trade` và Bitcoin unconfirmed transactions) **không cung cấp số dư tài khoản**. Mọi luật đều được thiết kế chỉ dựa trên thuộc tính sẵn có của sự kiện (giá trị, tần suất, độ phân tán số tiền, đồ thị chuỗi ví).

**6. Nếu mất mạng Internet lúc demo thì hệ thống có chết không?**
> **Trả lời:** Không ạ. Nhóm có 2 lớp dự phòng: (1) phát lại dữ liệu thật đã lưu trong HDFS Parquet bằng `batch/replay.py --shift-to-now`, hoặc (2) chạy nguồn `paysim` đọc từ file CSV cục bộ `data/paysim_sample.csv` với `--rate` tùy chỉnh.

---

### Nhóm B — Kafka & Phân vùng

**7. Tại sao chọn Kafka làm bộ đệm giữa Producer và Spark mà không đẩy thẳng từ WebSocket vào Spark?**
> **Trả lời:** Kafka tách biệt hoàn toàn tốc độ sản xuất và tiêu thụ (decoupling), chịu được tải đột biến (backpressure) khi Binance tăng vọt lên 700 ev/s, lưu bền vững theo offset cho phép **nhiều consumer độc lập** (cả `hdfs-sink` lẫn `speed-layer`) cùng đọc một luồng dữ liệu duy nhất và hỗ trợ đọc lại từ checkpoint khi Spark gặp sự cố.

**8. Giải thích cách chia Partition Key trong `ingestion/producer.py`.**
> **Trả lời:** Binance dùng `event_id` làm key để chia đều lưu lượng khổng lồ của 20 cặp USDT ra tất cả các partition (~33.3% mỗi partition), giúp các executor Spark không bị 1 partition tắc nghẽn. Ngược lại, các nguồn ví (`blockchain`, `injector`, `paysim`) dùng `sender` làm key để toàn bộ giao dịch của 1 ví nằm chung 1 partition, đảm bảo đúng thứ tự thời gian cho cửa sổ trượt.

**9. Kafka KRaft khác gì Kafka + ZooKeeper cũ?**
> **Trả lời:** KRaft (Kafka Raft) loại bỏ hoàn toàn cụm ZooKeeper rời; metadata cluster và việc bầu leader partition được đồng thuận trực tiếp giữa các controller broker qua Raft (`KAFKA_CONTROLLER_QUORUM_VOTERS`), giảm tài nguyên, đơn giản hóa vận hành và là kiến trúc mặc định duy nhất từ Kafka 4.x.

**10. Bật `enable_idempotence=True` trong `aiokafka` có tác dụng gì?**
> **Trả lời:** Khi producer gửi tin lên broker nhưng bị timeout nhận ACK và tự gửi lại, broker kiểm tra `(ProducerID, SequenceNumber)` để loại bỏ bản ghi trùng lặp, bảo đảm ngữ nghĩa ghi **chính xác một lần (exactly-once per partition)** ở phía producer.

**11. Nếu 1 broker Kafka chết giữa chừng thì điều gì xảy ra?**
> **Trả lời:** Ở cấu hình HA/Kubernetes (`3 brokers`, `replication_factor=2`, `min.insync.replicas=2`), mỗi partition có 1 leader và 1 follower trên 2 broker khác nhau. Khi 1 broker chết, Raft controller tự bầu follower còn sống làm leader mới trong vài giây; producer và Spark consumer tự cập nhật metadata và chạy tiếp với **0 bản ghi bị mất**.

---

### Nhóm C — Spark Structured Streaming, Watermark & 4 Luật

**12. Tại sao phải tách Speed Layer thành 4 Streaming Queries thay vì gom thành 1?**
> **Trả lời:** Thứ nhất, `window_alerts` (`burst`/`smurfing`) cần `outputMode("update")` để báo động ngay lập tức khi đủ ngưỡng, còn `relay_alerts` (stream-stream inner join) bắt buộc `outputMode("append")`. Thứ hai, `amount_alerts` cần nạp lại ngưỡng từ ES trong `foreachBatch` mỗi 5 phút. Tách 4 query giúp mỗi luật có checkpoint và tiến độ độc lập.

**13. Watermark 2 phút hoạt động thế nào? Nếu có sự kiện trễ 3 phút thì sao?**
> **Trả lời:** Spark lấy mốc thời gian sự kiện lớn nhất từng thấy trừ đi 2 phút làm ngưỡng watermark `W`. Sự kiện đến muộn hơn `W` (ví dụ trễ 3 phút) sẽ bị Spark bỏ qua không cập nhật state cửa sổ nữa, đổi lại Spark có thể **xóa state của các cửa sổ cũ hơn `W`** khỏi bộ nhớ để job chạy vô hạn mà không tràn RAM.

**14. Tại sao `burst` cần thêm điều kiện `n_times >= 5` ngoài `n_events >= 15`?**
> **Trả lời:** Vì trên mạng Bitcoin thật, một giao dịch rút tiền hàng loạt của sàn giao dịch (batch payout) có 20–50 đầu ra nhưng tất cả đều có **cùng 1 timestamp** của giao dịch gốc. Nếu chỉ đếm `n_events >= 15` sẽ bắt nhầm rất nhiều giao dịch sàn. Yêu cầu `n_times >= 5` phân biệt được "bắn nhiều giao dịch liên tiếp ở nhiều mốc thời gian" (`burst`) với "1 giao dịch multi-output".

**15. Tại sao `smurfing` dùng hệ số biến thiên `CV = std / avg <= 0.10` và phải có `when(avg_amount > 0)`?**
> **Trả lời:** Bản chất của smurfing (structuring) là chia một số tiền thành nhiều khoản nhỏ **gần bằng nhau** (lách ngưỡng) gửi cho nhiều ví (`n_receivers >= 8`), nên độ lệch chuẩn chia trung bình (`CV`) rất nhỏ (`<= 0.10`), bất kể đơn vị là 0.09 BTC hay 9,000 USD. Điều kiện `avg_amount > 0` tránh chia cho 0 khi gặp giao dịch "bụi" 0 BTC.

**16. Làm thế nào `relay_alerts` không bị nhiễu bởi giao dịch Bitcoin thật?**
> **Trả lời:** Trên Bitcoin, 37% đầu ra là **tiền thừa trả về chính ví gửi** (`sender == receiver`). Luật `relay_alerts` lọc bỏ ngay `sender != receiver`, đồng thời chặn vòng lặp `b_receiver != a_sender`, và chỉ ghép cặp khi chặng sau đi ra trong vòng `60 giây` với số tiền giữ lại `95%–100%` (khớp bản chất rửa tiền peeling chain trừ phí mạng).

**17. Tại sao cửa sổ 5 phút trượt mỗi 1 phút không tạo ra 5 cảnh báo trùng nhau cho 1 vụ `burst`?**
> **Trả lời:** Vì nhóm không đưa `window_start` vào khóa cảnh báo, mà băm `alert_id = sha1(rule | sender | first_event_ms)`. Cả 5 cửa sổ chồng lấn chứa cùng một chuỗi `burst` đều có chung `first_event_ms` → sinh ra đúng **1 `alert_id`** → khi `AlertSink` upsert vào Elasticsearch theo `_id = alert_id`, chỉ tồn tại đúng 1 tài liệu cảnh báo duy nhất.

**18. Vậy khi cửa sổ cập nhật lại lần thứ 2, `latency_ms` có bị ghi đè lớn lên không?**
> **Trả lời:** Không ạ! Trong `serving/es.py:bulk`, nhóm truyền `upsert_only=("detected_at", "latency_ms")`. Với tài liệu đã tồn tại, Elasticsearch chạy `update` chỉ ghi đè `n_events`, `amount_total`... còn `detected_at` và `latency_ms` chỉ ghi lúc `upsert` đầu tiên — giữ chính xác độ trễ phát hiện ban đầu.

---

### Nhóm D — Batch Layer, HDFS, F1-Tuning & Chấm điểm

**19. Tại sao HDFS lưu Parquet theo `date/hour` bằng `event_time` chứ không phải giờ hệ thống lúc Spark ghi?**
> **Trả lời:** Vì nếu Spark bị trễ hoặc đang phát lại dữ liệu cũ, dùng giờ hệ thống sẽ xếp lẫn sự kiện của ngày hôm qua vào thư mục hôm nay, làm sai lệch truy vấn thống kê theo giờ và phá hỏng `partition pruning` trong `batch/jobs.py:load_events()`.

**20. Tại sao bỏ ngưỡng cố định `p99.5` để chuyển sang F1-tuning trên `[0.99..0.9999]`?**
> **Trả lời:** Thực nghiệm trên 233,239 sự kiện thật trong HDFS cho thấy khối lượng giao dịch crypto có đuôi rất dày: mức `p99.5` cố định gây **1,156 cảnh báo giả trong 1 giờ** (Precision tụt còn `56.1%`). Khi chấm F1 từng ứng viên trên mỗi `asset` riêng biệt, các cặp thanh khoản lớn tự chọn ngưỡng chặt hơn (`p99.95`/`p99.99`), đưa cảnh báo giả trên luồng live 15s từ `10 → 0` và nâng F1 tổng từ `85.8% → 96.7%`.

**21. Giải thích cách tính Precision và Recall trong `LiveScore` (`streaming/metrics.py`).**
> **Trả lời:**
> - **Precision tính ở mức cảnh báo (alert-level):** `TP / (TP + FP)`. Một cảnh báo là TP khi đa số sự kiện bên trong có `is_injected=True`.
> - **Recall tính ở mức vụ việc (incident-level):** `len(incidents ∩ detected) / len(incidents)`. Một chuỗi `burst` 20 giao dịch chỉ tính là 1 vụ việc (`incident_key`); chỉ cần ít nhất 1 cảnh báo chứa sự kiện của vụ đó là tính đã phát hiện, tránh việc 1 vụ `burst` nặng gấp 20 lần 1 vụ `large_amount`.

**22. Khi Speed Layer restart thì `LiveScore` có mất không?**
> **Trả lời:** Đúng là bộ đếm lũy kế trong RAM của `LiveScore` sẽ đếm lại từ thời điểm restart — nhóm ghi rõ điều này trong docstring và phần Limitations. Tuy nhiên, **offset Kafka và state cửa sổ được lưu bền trong HDFS checkpoint**, mọi cảnh báo đã phát đều nằm trong ES `alerts`, và số liệu lịch sử đầy đủ luôn được Batch Layer tính lại chính xác tuyệt đối từ kho HDFS Parquet.

---

### Nhóm E — Serving, Kubernetes, Mở rộng & Chịu lỗi

**23. Tại sao chọn Grafana + Dashboard tự viết thay vì chỉ dùng Kibana?**
> **Trả lời:** Kibana tiêu tốn >1 GB RAM riêng nó, rất nặng khi chạy cùng Kafka + HDFS + Spark + ES trên laptop 6–8 GB RAM. Dashboard tự viết (`serving/dashboard.py`, thuần Python stdlib) chỉ tốn ~30 MB RAM, giao diện tối giản tập trung đúng 4 nhóm thông số cốt lõi, còn Grafana (~180 MB RAM) được tự động cấu hình sẵn (provisioning) để đáp ứng công cụ giám sát chuẩn ngành.

**24. Vì sao scale từ 1 core lên 6 cores tốc độ tăng `2.71×` chứ không phải `6×`?**
> **Trả lời:** Theo định luật Amdahl, trên tập 40,000 sự kiện (chỉ mất 1.5–4 giây), phần thời gian cố định không song song hóa được (lập kế hoạch Catalyst, khởi tạo task Spark, thu gom kết quả về Driver, ghi/đọc Parquet nhỏ) chiếm một tỷ trọng đáng kể. Khi tải tăng lớn hơn (`80k` → hàng triệu sự kiện), phần chi phí cố định này được dàn trải nên thông lượng hiệu dụng tăng mạnh lên **`32,135 ev/s`** ở mức tải 8×.

**25. Chứng minh hệ thống chịu lỗi không mất dữ liệu (zero data loss) như thế nào?**
> **Trả lời:** Nhóm kết hợp 3 lớp bảo vệ: (1) Kafka `RF=2` + `min.insync.replicas=2` + Producer `enable_idempotence=True`; (2) Spark Structured Streaming ghi offset đã xử lý vào **HDFS Checkpoint** (`offsets/` + `commits/`); (3) ghi Elasticsearch kiểu idempotent `upsert` theo `alert_id` và `doc_id`. Trong bài test crash-recovery thực tế (`scripts/benchmark_phase7.py`), khi ngắt đột ngột Spark giữa luồng ở sự kiện thứ 4,000 và để 8,000 sự kiện tiếp tục đổ vào, sau khi khởi động lại trên cùng checkpoint (2.47s), hệ thống xử lý đủ **`12,000 / 12,000`** sự kiện (`0` mất, `0` trùng) và khớp **`21 / 21`** cảnh báo.
