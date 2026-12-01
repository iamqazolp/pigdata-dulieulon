# Live Demo Runbook (Phase 8)

Tài liệu hướng dẫn trình diễn hệ thống **PigData** trực tiếp trên lớp, từ bản nhanh không cần Docker (2 phút) đến bản đầy đủ Docker Compose / Kubernetes / Chaos test, kèm phương án dự phòng khi mất Internet.

---

## 1. Demo Nhanh (2 phút · Không cần Docker)

Phù hợp khi trình bày trên máy giảng đường RAM thấp hoặc cần mở trực tiếp ngay:

### Bước 1 — Xem luồng trực tiếp đa nguồn + 4 mẫu gian lận + phân bố partition (6 giây)
```bash
uv run python scripts/demo_inspect.py --seconds 6
```
*Chứng minh:* kết nối thật tới Binance (20 cặp USDT) + Blockchain Bitcoin + Fraud Injector, chuẩn hóa 10 trường JSON và chia đều 3 partition (~33% mỗi partition).

### Bước 2 — Chạy toàn bộ bộ kiểm thử tự động (Parsers + Spark Streaming + Batch + Serving + K8s + Benchmarks)
```bash
uv run pytest -q
```

### Bước 3 — Mở giao diện Dashboard tối giản (`http://localhost:3000`)
```bash
uv run python -m serving.dashboard --port 3000
```
*Lưu ý:* Nếu Elasticsearch đang chạy ở `localhost:9200`, giao diện hiển thị chấm xanh **`Live`** và tự làm mới mỗi 10 giây. Nếu chưa bật Docker, giao diện tự chuyển sang chế độ **`Snapshot`** với số liệu thực từ đợt chạy Docker + PySpark (tuyệt đối không giả mạo trạng thái Live).

---

## 2. Demo Đầy đủ Toàn trình Lambda trên Docker Compose (5–7 phút)

### Bước 1 — Khởi động toàn bộ 13 dịch vụ (Kafka, Producers, HDFS, Spark, ES, Dashboard, Grafana)
```bash
docker compose up -d --build
```

### Bước 2 — Kiểm tra sức khỏe toàn hệ thống (HDFS + ES + Speed + Batch)
```bash
uv run python scripts/check_layers.py
```
Kiểm tra nhanh trên trình duyệt:
- **PigData Dashboard (clean UI):** `http://localhost:3000`
- **Grafana (auto-provisioned):** `http://localhost:3001`
- **Kafka UI:** `http://localhost:8081`
- **Spark Master UI:** `http://localhost:8080`
- **HDFS NameNode UI:** `http://localhost:9870`

### Bước 3 — Kích hoạt 1 lượt Batch Layer thủ công để xem F1-tuning ngưỡng
```bash
docker compose run --rm --no-deps batch-layer \
  spark-submit --conf spark.cores.max=1 /app/batch/run.py --hours 1 --every 0
```

---

## 3. Demo Chịu lỗi & Mở rộng (Phase 7)

### Chạy benchmark PySpark cục bộ (không cần Docker, ~70 giây)
```bash
uv run python scripts/benchmark_phase7.py
```
Xuất kết quả thực tế vào `docs/benchmarks/phase7_results.json` và 2 biểu đồ SVG vào `docs/charts/`.

### Thử nghiệm Chaos (Tắt Spark Worker / Kafka Broker giữa luồng trên cụm HA RF=2)
```bash
# Khởi động cụm HA (3 Kafka brokers RF=2, 6 partitions, 2 Spark workers)
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d

# Kịch bản 1: Tắt đột ngột 1 Spark worker giữa luồng
uv run python scripts/chaos_test.py --target docker --fault spark-worker

# Kịch bản 2: Tắt đột ngột 1 Kafka broker giữa luồng (RF=2 -> 0 mất dữ liệu)
uv run python scripts/chaos_test.py --target docker --fault kafka-broker
```

---

## 4. Phương án Dự phòng khi Mất Internet (Offline Fallback)

1. **Phát lại từ kho HDFS Parquet đã ghi trước đó:**
   ```bash
   docker compose exec speed-layer spark-submit /app/batch/replay.py \
     --since 2026-11-13T02:00 --until 2026-11-13T03:00 --shift-to-now --multiplier 2
   ```
2. **Hoặc phát lại từ tập CSV PaySim mẫu có sẵn trong repo (`data/paysim_sample.csv`):**
   ```bash
   uv run python -m ingestion --source paysim --csv data/paysim_sample.csv --rate 100
   ```
