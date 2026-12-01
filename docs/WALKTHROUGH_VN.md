# Walkthrough Toàn tập Pipeline PigData — Bản "Chống Sấy" Từ Con Số 0 (IT4931)

> **Mục đích tài liệu:** Đây là cẩm nang giải thích **toàn bộ đồ án PigData từ Phase 0 đến Phase 8 + Spark MLlib** theo lộ trình từ dễ đến sâu: bắt đầu bằng **bản tiếng Việt bình dân không thuật ngữ + từ điển giải ngố 74 khái niệm**, tiếp nối bằng **kiến trúc chi tiết**, **truy vết 2 gói tin thật**, **giải phẫu từng file mã nguồn**, **sổ tay tác chiến mở code tại chỗ** và **Ngân hàng 52 câu hỏi phản biện**.

---

## Mục lục
- [Phần 0 · Hiểu cả hệ thống từ con số 0 & Từ điển 74 thuật ngữ bình dân](#phần-0--hiểu-cả-hệ-thống-từ-con-số-0--từ-điển-74-thuật-ngữ-bình-dân)
- [Phần 1 · Bản đồ Toàn cảnh: Kiến trúc, Container, Port & File](#phần-1--bản-đồ-toàn-cảnh-kiến-trúc-container-port--file)
- [Phần 2 · Truy vết 2 Gói tin Thật Xuyên suốt từ WebSocket tới Dashboard UI](#phần-2--truy-vết-2-gói-tin-thật-xuyên-suốt-từ-websocket-tới-dashboard-ui)
- [Phần 3 · Giải phẫu Chi tiết Từng Tầng & Từng File Mã nguồn (Line-by-Line + Lý thuyết Bên dưới)](#phần-3--giải-phẫu-chi-tiết-từng-tầng--từng-file-mã-nguồn)
  - [3.1. Tầng Ingestion & Fraud Injector (`ingestion/`)](#31-tầng-ingestion--fraud-injector-ingestion)
  - [3.2. Tầng Message Queue — Apache Kafka 4.3 KRaft & Định lý CAP](#32-tầng-message-queue--apache-kafka-43-kraft--định-lý-cap)
  - [3.3. Tầng Speed Layer — Spark Structured Streaming, Watermark & 4 Luật (`streaming/`)](#33-tầng-speed-layer--spark-structured-streaming-watermark--4-luật-streaming)
  - [3.4. Tầng Storage & Batch Layer — HDFS Parquet, F1-Tuning & Replay (`batch/`)](#34-tầng-storage--batch-layer--hdfs-parquet-f1-tuning--replay-batch)
  - [3.5. Tầng Serving — Elasticsearch 5 Index, Dashboard UI & Grafana (`serving/`, `deploy/grafana/`)](#35-tầng-serving--elasticsearch-5-index-dashboard-ui--grafana-serving-deploygrafana)
  - [3.6. Hạ tầng Triển khai — Docker Compose Dev/HA & Kubernetes (`deploy/k8s/`)](#36-hạ-tầng-triển-khai--docker-compose-devha--kubernetes-deployk8s)
  - [3.7. Thực nghiệm Mở rộng, Chịu lỗi & 66 Automated Tests (`scripts/`, `tests/`)](#37-thực-nghiệm-mở-rộng-chịu-lỗi--66-automated-tests-scripts-tests)
  - [3.8. Tầng Machine Learning — Spark MLlib (`batch/ml.py` + Query #5 `ml`)](#38-tầng-machine-learning--spark-mllib-batchmlpy--query-5-ml)
- [Phần 4 · Sổ tay Tác chiến Bảo vệ Trực tiếp (Live Defense Playbook)](#phần-4--sổ-tay-tác-chiến-bảo-vệ-trực-tiếp-live-defense-playbook)
- [Phần 5 · Ngân hàng 52 Câu hỏi "Chống Sấy" (Chia 7 Nhóm, Có Bẫy & Số liệu Chứng minh)](#phần-5--ngân-hàng-52-câu-hỏi-chống-sấy)

---

## Phần 0 · Hiểu cả hệ thống từ con số 0 & Từ điển 74 thuật ngữ bình dân

### 0.1. Bức tranh toàn cảnh trong 2 phút (Không dùng thuật ngữ khó)

Hãy tưởng tượng **PigData giống như phòng an ninh chống gian lận của một ngân hàng rất đông khách**, mỗi giây có hàng chục đến hàng chục nghìn giao dịch chảy qua. Một nhân viên ngồi xem bằng mắt hay một chương trình Python đơn lẻ sẽ lập tức quá tải hoặc sập khi khách đông đột biến. Vì vậy, chúng ta chia phòng an ninh này thành **6 bộ phận chuyên biệt**:

1. **Cửa nhận dữ liệu (`Ingestion`):** Giống các máy ghi nhận giao dịch quẹt thẻ liên tục từ bên ngoài (sàn Binance + mạng Bitcoin), kèm thêm một **"diễn viên đóng vai kẻ gian" (`Fraud Injector`)** thỉnh thoảng trà trộn ~2% giao dịch gian lận có đánh dấu sẵn để ta tự đo xem đội bảo vệ bắt giỏi hay dở. Mọi giao dịch dù đến từ đâu đều được chép lại vào **cùng 1 mẫu phiếu chuẩn gồm 10 ô** (`Schema`).
2. **Băng chuyền xếp hàng (`Apache Kafka`):** Thay vì đổ thẳng giao dịch vào máy tính phân tích (dễ nghẽn hoặc mất dữ liệu khi máy phân tích khởi động lại), tất cả phiếu được đặt lên **băng chuyền 3 làn chạy song song**. Điểm đặc biệt: băng chuyền **không xóa phiếu khi có người đọc** — nên 2 bộ phận phía sau có thể tự do đọc cùng 100% dữ liệu ở tốc độ khác nhau.
3. **Nhà kho lưu hồ sơ gốc (`HDFS` + `Parquet`):** Bộ phận thủ kho (`hdfs-sink`) cứ 30 giây gom phiếu trên băng chuyền cất vào kho lưu trữ lâu dài, xếp gọn theo ngăn `ngày/giờ` và nén theo cột (`Parquet`) để sau này tìm siêu nhanh và **không bao giờ sửa hay xóa dữ liệu gốc**.
4. **Đội bảo vệ soi trực tiếp (`Spark Speed Layer`):** Cứ 10 giây đọc ngay phiếu mới trên băng chuyền để hú còi báo động tức thì nếu thấy 1 trong 4 dấu hiệu bất thường (**chuyển cục tiền quá lớn**, **bắn dồn dập nhiều lần**, **chia nhỏ tiền đều tăm tắp**, **chuyền tay rửa tiền qua nhiều ví trong 60 giây**) **HOẶC** bị **trợ lý AI (`Spark MLlib`)** chấm điểm nguy cơ gian lận cao (`>= 65%`).
5. **Phòng phân tích tổng kết cuối giờ (`Batch Layer` + `Spark MLlib`):** Mỗi tiếng 1 lần, phòng này mở toàn bộ hồ sơ 24 giờ qua trong kho HDFS ra xem lại: tính toán lại **ngưỡng tiền bao nhiêu là hợp lý nhất** cho từng đồng coin (để không bắt oan cá voi thật), đồng thời **huấn luyện lại bộ não AI (`RandomForest`)** trên dữ liệu mới nhất. Sau đó, phòng này tự gửi "ngưỡng mới" (5 phút cập nhật 1 lần) và "não AI mới" (15 phút cập nhật 1 lần) ngược lại cho Đội bảo vệ trực tiếp → tạo thành **2 vòng tự cải thiện khép kín**.
6. **Sổ tra cứu & Màn hình giám sát (`Elasticsearch` + `Dashboard` + `Grafana`):** Mọi còi báo động, điểm số chính xác (`Precision / Recall / F1`) và lưu lượng đều được ghi vào công cụ tra cứu nhanh (`Elasticsearch`) để hiện lên **Màn hình giám sát (`Dashboard :3000`)** cho người vận hành xem và lọc ngay lập tức. Toàn bộ 6 bộ phận được đóng gọn trong các "thùng hàng tiêu chuẩn" (`Docker`) và có thể chạy rải đều trên nhiều máy chủ chống sập (`Kubernetes K3s`).

---

### 0.2. Từ điển "Giải ngố" 74 thuật ngữ & khái niệm cốt lõi (Tra nhanh theo tầng)

#### Nhóm 1 · Kiến trúc & Tư duy Big Data
- **Big Data Pipeline (Dây chuyền dữ liệu lớn):** Chuỗi nhiều bước nối tiếp nhau (thu thập → xếp hàng → lưu kho / phân tích → hiển thị) được thiết kế để chịu được lưu lượng lớn và tự phục hồi khi có máy hỏng.
- **Near Real-time (Gần thời gian thực):** Phát hiện và báo động chỉ sau vài giây kể từ khi giao dịch phát sinh (trong PigData trung vị là `7.1–14.2 giây`).
- **Lambda Architecture (Kiến trúc Lambda):** Mô hình chia hệ thống làm **2 nhánh song song** cùng đọc chung 1 nguồn dữ liệu: **Speed Layer** (nhanh, báo động ngay trong vài giây) và **Batch Layer** (chậm hơn, mỗi giờ đọc toàn bộ lịch sử để tính thật chuẩn và hiệu chỉnh lại nhánh nhanh).
- **Speed Layer (Tầng Tốc độ):** Nhánh xử lý tức thời chạy 24/7 trên luồng dữ liệu đang chảy (Spark Structured Streaming), nhiệm vụ là hú còi cảnh báo sớm nhất có thể.
- **Batch Layer (Tầng Xử lý theo lô):** Nhánh xử lý định kỳ (mỗi giờ 1 lần) đọc toàn bộ dữ liệu lịch sử từ HDFS để tính báo cáo chính xác, tối ưu ngưỡng tiền và huấn luyện lại mô hình AI.
- **Serving Layer (Tầng Phục vụ):** Nơi tổng hợp kết quả từ cả Speed Layer và Batch Layer (Elasticsearch) để web Dashboard và Grafana truy vấn hiển thị trong vài mili-giây.
- **Hybrid Detection (Phát hiện lai Rule + ML):** Chạy song song **Luật cứng** (dễ giải thích, độ chuẩn 98.1%) và **AI Học máy Spark MLlib** (linh hoạt, tóm gọn các ca cố tình lách ngay dưới ngưỡng cứng, đẩy tỷ lệ bắt trúng lên 100%).
- **Closed Feedback Loop (Vòng phản hồi kín):** Cơ chế hệ thống tự học và tự nâng cấp mình mà không cần con người sửa code bằng tay: Batch Layer tính ngưỡng mới → ghi lên ES → Speed Layer tự nạp lại mỗi 5 phút; Batch Layer huấn luyện mô hình AI mới → lưu xuống HDFS → Speed Layer tự nạp lại mỗi 15 phút.

#### Nhóm 2 · Nguồn dữ liệu & Kịch bản gian lận
- **Ingestion (Tầng Thu thập):** Các chương trình kết nối ra nguồn dữ liệu ngoài (sàn giao dịch, mạng blockchain), chuẩn hóa dữ liệu về 1 định dạng chung rồi đẩy vào Kafka.
- **WebSocket (`wss://`):** Kết nối mạng 2 chiều giữ mở liên tục như một cuộc gọi điện thoại đang nối máy — máy chủ có giao dịch mới là đẩy xuống ngay tức thì, khác với HTTP phải hỏi từng lần.
- **`@trade` (Binance trade stream):** Luồng dữ liệu công khai của sàn Binance phát trực tiếp từng lệnh mua/bán vừa khớp xong của 20 đồng tiền điện tử phổ biến.
- **UTXO & Bitcoin Mempool:** Trong Bitcoin, một giao dịch thường lấy 1 "tờ tiền" lớn thanh toán rồi tự trả phần **tiền thừa về lại chính ví của người gửi** (gọi là self-change, chiếm ~37% số giao dịch — giống đưa 500k mua món 100k rồi nhận lại 400k); **Mempool** là phòng chờ chứa các giao dịch mới phát ra đang đợi thợ đào đóng vào khối.
- **Bech32 (`bc1q...`):** Định dạng địa chỉ ví Bitcoin hiện đại bắt đầu bằng `bc1q`, được Fraud Injector dùng để tạo địa chỉ ví giả lập giống hệt thực tế.
- **Exponential Backoff & Mirror:** Khi mất mạng, chương trình chờ 1s → 2s → 4s → ... tối đa 30s rồi mới kết nối lại (tránh spam sập máy chủ) và tự xoay sang máy chủ dự phòng (**mirror**).
- **Schema (Lược đồ 10 trường):** Khuôn mẫu cố định quy định mọi sự kiện đều phải có đúng 10 cột (`event_id`, `timestamp`, `source`, `sender`, `receiver`, `amount`, `price`, `type`, `is_injected`, `fraud_pattern`).
- **Fraud Injector (Bộ tiêm gian lận):** Thành phần tự tạo ~2% giao dịch gian lận giả lập theo 4 kịch bản rõ ràng trộn chung vào luồng thật, có gắn nhãn đáp án để đo đạc khách quan `Precision / Recall / F1`.
- **4 kịch bản gian lận (`large_amount`, `burst`, `smurfing`, `rapid_relay`):** (1) **Large Amount**: 1 giao dịch số tiền khổng lồ vượt ngưỡng; (2) **Burst**: 1 ví bắn dồn dập 15–25 lệnh trong vài giây; (3) **Smurfing**: chia nhỏ tiền thành 8–12 khoản gần bằng nhau tăm tắp để lách luật; (4) **Rapid Relay**: chuyền tiền liên hoàn qua 4–6 ví trung gian trong vài giây để rửa tiền.
- **PaySim:** Bộ dữ liệu mô phỏng giao dịch tiền di động kinh điển trong nghiên cứu chống gian lận, dùng làm nguồn phát lại dự phòng khi thuyết trình không có Internet.
- **Weighted Deficit/Credit Round-Robin:** Thuật toán chia lượt phát sinh kịch bản gian lận sao cho **tỷ lệ số giao dịch** đúng bằng mục tiêu (`35% / 25% / 25% / 15%`), vì 1 vụ Burst gồm 20 giao dịch còn 1 vụ Large Amount chỉ gồm 1 giao dịch.

#### Nhóm 3 · Hàng đợi tin nhắn — Apache Kafka
- **Message Queue / Apache Kafka:** "Băng chuyền trung chuyển" siêu nhanh và bền bỉ đứng giữa nguồn phát và bộ xử lý, giúp chống quá tải khi lưu lượng tăng đột ngột và tách rời các tầng không phụ thuộc trực tiếp vào nhau.
- **Producer / Consumer:** **Producer** là bên đẩy dữ liệu vào Kafka (các container `ingest-*`); **Consumer** là bên đọc dữ liệu từ Kafka ra xử lý (`hdfs-sink` và `speed-layer`).
- **Topic:** Tên của 1 dòng sự kiện logic trong Kafka (PigData dùng chung 1 topic tên là `transactions`).
- **Partition (Phân vùng):** Một Topic được chia thành nhiều làn song song (3 làn ở Dev, 6 làn ở HA/K8s) để nhiều máy/nhân Spark có thể đọc và xử lý đồng thời.
- **Partition Key & Murmur2:** Khóa định tuyến quyết định gói tin rơi vào làn nào nhờ thuật toán băm `murmur2`: cùng khóa chắc chắn rơi vào cùng 1 làn và giữ đúng thứ tự trước-sau.
- **Data Skew (Lệch tải phân vùng):** Tình trạng tải phân bố không đều (trước khi sửa, `BTCUSDT` + `ETHUSDT` dồn 85.2% tin vào riêng Partition 2 khiến 2 làn kia rảnh rỗi); sửa bằng cách băm `event_id` cho Binance giúp 3 làn đều tăm tắp `34% / 33% / 33%`.
- **Offset:** Số thứ tự tăng dần (`0, 1, 2...`) của từng bản tin trong một Partition. Kafka giữ bản tin trên đĩa chứ không xóa ngay sau khi đọc, nên mỗi Consumer chỉ cần nhớ số offset mình đang đọc tới.
- **Broker:** Một máy chủ Kafka thực sự lưu trữ các Partition và phục vụ yêu cầu đọc/ghi.
- **KRaft (Kafka Raft):** Chế độ hiện đại của Kafka 4.x giúp cụm broker tự đồng bộ metadata và bầu thủ lĩnh bằng giao thức Raft mà không cần cài thêm cụm ZooKeeper rườm rà.
- **Replication Factor (`RF`):** Số bản sao của mỗi Partition nằm trên các Broker khác nhau (`RF=1` không có bản dự phòng; `RF=2` hoặc `3` giúp chết 1 máy vẫn còn nguyên dữ liệu).
- **ISR & `min.insync.replicas`:** **ISR** (In-Sync Replicas) là tập các máy sao lưu đang chép kịp thời với máy chính; **`min.insync.replicas=2`** quy định phải có ít nhất 2 máy lưu xong mới được báo ghi thành công.
- **`acks=all` & Idempotence (Lũy đẳng):** Producer chỉ yên tâm khi toàn bộ máy trong ISR đã xác nhận lưu xong (`acks=all`), đồng thời gắn số thứ tự gói tin (`enable_idempotence`) để nếu mạng lag gửi lại thì Kafka tự loại bản trùng.
- **`linger_ms` (`20ms`):** Producer chờ nhẹ 20 mili-giây để gom nhiều tin lẻ thành 1 gói mạng lớn trước khi gửi, tăng tốc thông lượng gấp nhiều lần.
- **Định lý CAP (`CP` vs `AP`):** Khi cụm máy chủ bị đứt mạng/sập node, hệ thống phân tán chỉ được chọn 1 trong 2: **CP** (nhất quán & không mất dữ liệu, chấp nhận tạm dừng ghi khi thiếu máy — cấu hình HA mặc định `RF=2, min.ISR=2`) hoặc **AP** (ưu tiên ghi liên tục). Muốn vừa chịu chết 1 máy vừa ghi liên tục thì nâng lên `RF=3, min.ISR=2`.

#### Nhóm 4 · Xử lý luồng — Apache Spark
- **Apache Spark & Structured Streaming:** Hệ thống tính toán phân tán xử lý lượng dữ liệu lớn trên nhiều lõi CPU/nhiều máy; **Structured Streaming** cho phép viết code xử lý luồng dữ liệu vô tận y hệt viết câu truy vấn bảng SQL bình thường.
- **Spark Driver vs Spark Executor (JVM):** **Driver** (`speed-layer`) là "não điều phối" chạy code Python `main()`, giữ các bộ nhớ đệm (`LiveScore`, `ThresholdCache`, `ModelCache`); **Executor** (`spark-worker`) là các tiến trình Java (**JVM**) thực sự kéo dữ liệu từ Kafka và chia nhau chạy tính toán song song.
- **Micro-batch & Trigger (`10s` / `30s`):** Spark không xử lý lẻ từng gói tin mà cứ mỗi nhịp **Trigger** (`10 giây` cho Speed Layer, `30 giây` cho HDFS Sink) gom toàn bộ tin vừa đến thành 1 mẻ nhỏ để xử lý rất hiệu quả.
- **Sliding Window (`5m / 1m`):** Khung thời gian dài **5 phút** trượt tiến lên từng nấc **1 phút** (`[10:00–10:05)`, `[10:01–10:06)`...), dùng để đếm tổng số lệnh của 1 ví trong 5 phút gần nhất.
- **Watermark (`2m`):** Mốc thời gian `max_event_time - 2 phút`. Gói tin đến muộn do lag mạng trong vòng 2 phút vẫn được nhận; quá mốc này Spark sẽ đóng sổ và **dọn sạch trạng thái cũ khỏi RAM** để không bị tràn bộ nhớ.
- **State Store:** Bộ nhớ tạm trong RAM của Spark giữ số liệu cộng dồn (số lệnh, số ví nhận, độ lệch chuẩn...) của các cửa sổ đang mở.
- **`outputMode` (`update` vs `append`):** **`update`** xuất ngay dòng cảnh báo ở nhịp 10s đầu tiên ngay khi cửa sổ vừa vượt ngưỡng (nên báo động chỉ mất ~7s dù cửa sổ rộng 5 phút); **`append`** chỉ xuất duy nhất 1 lần sau khi cửa sổ đã chốt hẳn qua Watermark.
- **Broadcast Join vs Shuffle Join:** Khi nối luồng giao dịch khổng lồ với bảng 22 ngưỡng tiền nhỏ xíu (~2 KB), **Broadcast Join** gửi thẳng bản sao 2 KB đó cho từng Executor tự nối tại chỗ (**0 tốn băng thông mạng**), tránh **Shuffle Join** phải bắn tung hàng trăm nghìn giao dịch qua mạng.
- **Self-Join (Tự nối luồng):** Tự ghép luồng giao dịch với chính nó để tìm cặp (giao dịch A gửi tiền VÀO ví X → giao dịch B ví X chuyển tiền RA trong vòng 60 giây) nhằm phát hiện rửa tiền Rapid Relay.
- **Checkpoint & WAL (Write-Ahead Log):** Thư mục trên HDFS ghi lại chính xác vị trí offset Kafka đã xử lý và đã hoàn thành (WAL = sổ ghi trước khi làm). Nếu container Spark sập đột ngột, bật lại sẽ đọc Checkpoint chạy tiếp đúng từ chỗ dở — **0 mất tin, 0 xử lý thiếu**.
- **OOM (Out Of Memory):** Lỗi chương trình ngốn vượt quá giới hạn RAM nên bị hệ điều hành giết ngang (phòng tránh bằng Watermark 2m, unpersist cache và giới hạn heap).
- **Event Time vs Processing Time:** **Event Time** là thời điểm giao dịch thực sự xảy ra (do Binance/Bitcoin đóng dấu); **Processing Time** là giờ đồng hồ trên máy mình lúc nhận được tin. Luôn phải tính cửa sổ theo Event Time để mạng lag hay chạy `replay.py` vẫn cho kết quả đúng hệt nhau.
- **ANSI Mode (Spark 4):** Chế độ kiểm tra nghiêm ngặt mặc định từ Spark 4.0: bắt lỗi ngay khi tràn số nguyên 32-bit hay chia 0 thay vì âm thầm tạo ra số sai (nên code phải dùng `F.timestamp_millis` thay vì ép kiểu `int`).

#### Nhóm 5 · Lưu trữ phân tán — HDFS & Parquet
- **HDFS (Hadoop Distributed File System):** Hệ thống lưu trữ tệp phân tán có thể mở rộng ra hàng trăm ổ đĩa/máy chủ, dùng làm kho dữ liệu gốc (**Master Dataset**) của Kiến trúc Lambda.
- **NameNode vs DataNode:** **NameNode** là "thủ thư" chỉ lưu cây thư mục và bản đồ xem mảnh dữ liệu nằm ở đâu; **DataNode** là "nhà kho" trực tiếp giữ các khối dữ liệu thực trên ổ cứng.
- **Parquet & Snappy:** Định dạng tệp lưu dữ liệu **theo cột** (tất cả giá trị cột `amount` nằm sát nhau, cột `asset` nằm sát nhau) kết hợp thuật toán nén nhẹ **Snappy**, vừa gọn dung lượng vừa tăng tốc đọc phân tích gấp nhiều lần so với file văn bản JSON/CSV.
- **Partition Pruning & Column Pruning:** Hai kỹ thuật tăng tốc cốt lõi của Big Data: **Partition Pruning** bỏ qua toàn bộ thư mục `date/hour` nằm ngoài 24 giờ gần nhất; **Column Pruning** chỉ đọc đúng 4/15 cột cần dùng trong file Parquet.
- **Small Files Problem (Bài toán quá nhiều file nhỏ):** Vì mỗi file trên HDFS đều tốn bộ nhớ RAM trên NameNode để lập mục lục, ghi hàng triệu file vài KB sẽ làm tràn RAM NameNode → nên `hdfs-sink` gom 30 giây mới ghi 1 file Parquet lớn.
- **Append-only / Immutable (Bất biến):** Dữ liệu gốc ghi xuống HDFS chỉ được thêm mới, không bao giờ sửa đè hay xóa — nhờ vậy nếu nâng cấp luật hay đổi mô hình AI, ta luôn có thể tính lại toàn bộ lịch sử từ đầu.
- **Replay (Phát lại dữ liệu):** Script `batch/replay.py` đọc lại dữ liệu thật đã lưu trong HDFS, dịch mốc thời gian về hiện tại (`--shift-to-now`) và bơm lại vào Kafka với tốc độ tăng `1× → 8×` để kiểm tra khả năng chịu tải của hệ thống.

#### Nhóm 6 · Đo lường & Machine Learning (Spark MLlib)
- **Ground Truth (Nhãn chuẩn / Đáp án gốc):** Cờ `is_injected` xác nhận sự kiện nào thực sự là gian lận. Cờ này chỉ dùng để chấm điểm và làm nhãn `y` khi huấn luyện AI — tuyệt đối không được dùng trong điều kiện luật hay đầu vào dự đoán.
- **TP / FP / FN:** Ba ô cốt lõi để chấm điểm hệ thống cảnh báo: **TP (True Positive)** = báo động đúng kẻ gian; **FP (False Positive)** = báo động oan người bình thường; **FN (False Negative)** = bỏ lọt kẻ gian không báo.
- **Precision (Độ chuẩn xác = `TP / (TP + FP)`):** Trong số tất cả cảnh báo phát ra, bao nhiêu % là gian lận thật. Precision cao giúp chuyên viên không bị "ngợp" trong biển báo động giả.
- **Recall (Độ phủ = `TP / (TP + FN)`):** Trong số tất cả các vụ gian lận thực sự xảy ra, hệ thống bắt trúng được bao nhiêu %. Recall cao giúp không bỏ lọt tội phạm.
- **F1-Score (`2 × P × R / (P + R)`):** Điểm tổng hợp cân bằng giữa Precision và Recall. Muốn F1 cao thì cả 2 chỉ số phải cùng tốt — dùng làm thước đo chuẩn để chọn ngưỡng tiền và chọn mô hình AI.
- **Alert-level Precision vs Incident-level Recall:** Precision đếm trên từng cảnh báo lẻ (vì mỗi cảnh báo là 1 lần chuyên viên phải kiểm tra), còn Recall gom mọi giao dịch của cùng 1 vụ tấn công về 1 mã `incident_key` (để 1 vụ Burst 20 lệnh không có trọng số gấp 20 lần 1 vụ Large Amount 1 lệnh).
- **Quantile / Phân vị (`p99.5`, `p99.99`):** Mức ngưỡng cắt theo phần trăm dữ liệu: `p99.5` nghĩa là 99.5% giao dịch sạch nằm dưới ngưỡng và **0.5% giao dịch sạch vẫn vượt qua** (trên 233,239 giao dịch/giờ, 0.5% chính là ~1,166 báo động giả!).
- **CV (Coefficient of Variation = Hệ số biến thiên):** Tỷ số `độ lệch chuẩn / trung bình` (`std / avg`). Nếu kẻ gian chia nhỏ tiền thành các khoản gần bằng nhau (`0.088, 0.091, 0.089 BTC`) thì CV cực nhỏ (`<= 0.10`), đúng cho mọi đơn vị tiền tệ.
- **Spark MLlib & Feature (Đặc trưng hành vi):** **Spark MLlib** là thư viện học máy phân tán chạy trực tiếp trong Spark; **Feature** là 11 chỉ số mô tả hành vi giao dịch (quy mô tiền, tỷ lệ so với ngưỡng, tần suất gửi, số ví nhận, độ đều CV, tự chuyển tiền thừa, chênh lệch rửa tiền...) làm đầu vào cho mô hình học.
- **Data Leakage (Rò rỉ đáp án):** Sai lầm phổ biến nhất trong ML khi vô tình đưa cột tiết lộ đáp án (như `source="injector"` hay `event_id` chứa chữ `burst`) vào danh sách Feature — làm mô hình đạt điểm giả 100% lúc thi nhưng vô dụng ngoài đời.
- **Class Imbalance & `class_weight`:** Vì giao dịch gian lận chỉ chiếm ~2–3%, mô hình rất dễ "lười" đoán mọi thứ đều sạch để đạt 97% độ đúng. Ta gắn trọng số phạt nặng hơn (`class_weight = min(sạch / gian_lận, 25.0)`) để buộc mô hình phải nghiêm túc học cách nhận diện gian lận.
- **Train / Test Holdout & Incident-Grouped Split:** Tách 80% dữ liệu để huấn luyện và giấu 20% chưa từng thấy để thi thật; gom theo `incident_key` trước khi chia để các lệnh của cùng 1 vụ gian lận không bị xé đôi nửa học nửa thi.
- **RandomForest, GBT & AUC-ROC / AUC-PR:** **RandomForest** là hội đồng 40 cây quyết định bỏ phiếu độc lập; **GBT (Gradient Boosted Trees)** là 30 cây học nối tiếp, cây sau tập trung sửa lỗi của cây trước. **AUC-ROC** và **AUC-PR** đo chất lượng phân tách kẻ gian trên mọi mức ngưỡng xác suất (0–100%), trong đó **AUC-PR** là thước đo khắt khe và đáng tin cậy nhất cho bài toán gian lận mất cân bằng.

#### Nhóm 7 · Tầng Serving, Dashboard & Hạ tầng Docker / Kubernetes
- **Elasticsearch (Index, Document, Keyword, Aggregation):** Kho tìm kiếm và phân tích tốc độ cao: `Index` tương đương 1 bảng dữ liệu (PigData có 5 index), `Document` là 1 bản ghi JSON, kiểu `keyword` bật cấu trúc cột (**Doc Values**) giúp gom nhóm thống kê (`Aggregation`) trả về Dashboard trong vài mili-giây.
- **Bulk NDJSON & Upsert (`upsert_only`):** Thay vì gửi lẻ từng cảnh báo, `AlertSink` gom thành 1 gói nhiều dòng JSON (**Bulk NDJSON**) gửi 1 lần; lệnh **Upsert** nghĩa là "nếu cảnh báo đã tồn tại thì cập nhật số mới, chưa có thì chèn mới", riêng `detected_at` và `latency_ms` chỉ ghi lúc tạo lần đầu (`upsert_only`) để giữ đúng độ trễ phát hiện ban đầu.
- **SHA-1 & Idempotent Alert ID:** Dùng hàm băm mật mã `SHA-1` tạo mã định danh cố định từ `(tên luật | ví | thời điểm đầu)` → dù 5 cửa sổ trượt liên tiếp cùng phát hiện 1 vụ Burst, tất cả đều ghi đè vào **đúng 1 bản ghi duy nhất** không bao giờ bị nhân đôi.
- **Grafana & Auto-Provisioning:** Hệ thống vẽ biểu đồ thời gian thực kết nối trực tiếp Elasticsearch, được nạp sẵn file JSON cấu hình để khởi động lên là có ngay dashboard giám sát mà không cần bấm vẽ tay.
- **Docker, Container, Bridge Network & Volume:** **Container** đóng gói trọn vẹn code + thư viện thành 1 hộp độc lập chạy ở máy nào cũng giống nhau; **Bridge Network** cho các hộp gọi nhau bằng tên (`kafka:29092`); **Volume** gắn ổ đĩa bền bỉ để tắt container không mất dữ liệu HDFS/ES.
- **JVM Heap (`512m`):** Trần bộ nhớ RAM cấp riêng cho máy ảo Java của từng dịch vụ (Kafka, Elasticsearch, Spark) để toàn bộ 15 container chạy mượt trên laptop 6 GB RAM.
- **Kubernetes (K3s) & Các đối tượng cốt lõi:** Hệ thống điều phối container trên nhiều máy chủ: **Pod** (đơn vị chạy container nhỏ nhất), **Deployment** (dịch vụ không lưu đĩa, chết tự đẻ lại), **StatefulSet + PVC** (cơ sở dữ liệu có tên cố định và ổ đĩa gắn chặt như Kafka/HDFS/ES), **CronJob** (chạy Batch mỗi giờ rồi tự trả RAM), **`podAntiAffinity`** (ép các bản sao đặt ở máy vật lý khác nhau chống mất điện 1 máy), **PDB** (cam kết luôn giữ tối thiểu 1 bản sống khi bảo trì).
- **Soak Test, Throughput (`ev/s`) & Latency (`p50`):** **Soak Test** là chạy hệ thống liên tục 13+ giờ với dữ liệu thật để chứng minh độ ổn định; **Throughput** là tốc độ xử lý tối đa tính bằng số sự kiện/giây (`32,135 ev/s`); **Latency p50** là độ trễ trung vị (50% cảnh báo nổ ra nhanh hơn mốc này, `7.1–14.2s`).

---

## Phần 1 · Bản đồ Toàn cảnh: Kiến trúc, Container, Port & File

### 1.1. Sơ đồ 6 Chặng của Kiến trúc Lambda

```mermaid
flowchart LR
    subgraph CH1["Chặng 1: Ingestion (Python asyncio)"]
        B["Binance WS\n20 USDT pairs"]
        BC["Blockchain WS\nBTC UTXO"]
        FI["Fraud Injector\n~2%, 4 patterns"]
        PS["PaySim CSV\nOffline fallback"]
    end

    subgraph CH2["Chặng 2: Kafka 4.3 KRaft"]
        K["Topic: transactions\nDev: 1 broker, 3p, RF=1\nHA/K8s: 3 brokers, 6p, RF=2"]
    end

    subgraph CH3["Chặng 3: Decode & Enrich"]
        DEC["streaming/schema.py\nfrom_json + event_time\n+ asset + incident_key"]
    end

    subgraph CH4["Chặng 4: Storage, Batch & MLlib"]
        SINK["batch/hdfs_sink.py\nParquet date/hour UTC"]
        HDFS["HDFS Master Dataset\n/pigdata/events + models"]
        REP["batch/replay.py\n--shift-to-now --multiplier"]
        BT["batch/jobs.py + ml.py + run.py\nHourly · Eval · F1 Tune · RF/GBT"]
    end

    subgraph CH5["Chặng 5: Speed Layer (5 Streaming Queries)"]
        Q1["Query 1: amount\nBroadcast thresholds"]
        Q2["Query 2: window\nburst + smurfing, update mode"]
        Q3["Query 3: relay\nSelf-join 60s, append mode"]
        Q4["Query 4: ml\nSpark MLlib RF scoring"]
        Q5["Query 5: traffic\nLiveScore + realtime_view"]
    end

    subgraph CH6["Chặng 6: Serving & Visualization"]
        ES["Elasticsearch 8.19\nalerts · metrics · realtime_view\nbatch_view · thresholds"]
        UI["PigData Dashboard :3000\nGrafana :3001"]
    end

    B --> K
    BC --> K
    FI --> K
    PS --> K

    K --> DEC
    DEC --> SINK --> HDFS
    HDFS --> REP -.-> K
    HDFS --> BT

    DEC --> Q1 --> ES
    DEC --> Q2 --> ES
    DEC --> Q3 --> ES
    DEC --> Q4 --> ES
    DEC --> Q5 --> ES
    BT --> ES
    BT -. "HDFS ML model reload mỗi 15 phút" .-> Q4
    ES -. "ThresholdCache reload mỗi 5 phút" .-> Q1
    ES --> UI
```

**Nếu chỉ có 30 giây để mở bài trước giảng viên, hãy nói đúng 4 câu này:**
1. **Dữ liệu đầu vào:** Hệ thống trộn ~98% giao dịch tài chính thời gian thực từ **Binance WebSocket** (20 cặp USDT) và **Bitcoin Mempool** (Blockchain.info) với ~2% giao dịch gian lận có nhãn (`is_injected=true`) do **Fraud Injector** sinh theo 4 kịch bản, chuẩn hóa về chung **1 schema 10 trường** trước khi đưa vào **Apache Kafka 4.3 KRaft**.
2. **Hai nhánh Lambda đọc độc lập từ Kafka:** Nhánh **Batch** dùng `hdfs-sink` lưu toàn bộ dữ liệu gốc bất biến xuống **HDFS dạng Parquet** phân vùng `date/hour` (UTC); mỗi giờ `batch-layer` chạy lại để tính thống kê, đánh giá lịch sử, **tối ưu ngưỡng số tiền theo F1** cho từng tài sản và **huấn luyện mô hình Spark MLlib (`RandomForest` / `GBT`)** lưu xuống HDFS `/pigdata/models/fraud_ml`.
3. **Nhánh Speed Layer (Hybrid Rule + MLlib):** Chạy **5 Spark Structured Streaming queries song song** (`amount`, `window`, `relay`, `ml`, `traffic` — mỗi query có checkpoint HDFS riêng, watermark 2 phút), tự nạp lại ngưỡng F1 từ ES mỗi **5 phút** (`ThresholdCache`) và nạp lại mô hình MLlib từ HDFS mỗi **15 phút** (`ModelCache`), tính trực tuyến `Precision / Recall / F1` (`LiveScore`).
4. **Tầng Serving & Hạ tầng:** Toàn bộ cảnh báo, chỉ số, góc nhìn realtime/batch, kết quả ML và ngưỡng được phục vụ qua **5 index Elasticsearch**, hiển thị trên **PigData Dashboard tối giản** (`:3000`) cùng **Grafana auto-provisioned** (`:3001`); toàn cụm triển khai được trên cả **Docker Compose Dev/HA** và **Kubernetes (K3s + Operators)**.

#### Giải thích kỹ từng khối & từng mũi tên trên Sơ đồ Kiến trúc

**1) Tại sao phải tách 2 nhánh Lambda (Speed + Batch) thay vì 1 nhánh duy nhất?**
- **Nếu CHỈ có Speed Layer:** Báo động nhanh (~7–14s), nhưng không có kho dữ liệu lịch sử → ngưỡng tiền phải đặt cố định (gây bão 1,156 báo động giả ở `p99.5`), không thể huấn luyện lại AI MLlib, và khi sửa luật không có dữ liệu cũ để chạy lại.
- **Nếu CHỈ có Batch Layer:** Tính toán cực chuẩn trên toàn bộ lịch sử 24h và huấn luyện AI tốt, nhưng phải chờ 1 giờ mới biết có gian lận — quá muộn để chặn giao dịch tài chính.
- **Ghép 2 nhánh + 2 vòng phản hồi kín:** Nhánh Speed lo **tốc độ** (~7–14s), nhánh Batch lo **độ chuẩn & tự học** (ngưỡng F1 + mô hình MLlib), rồi tự động truyền ngược về nâng cấp nhánh Speed (mỗi 5 phút cho ngưỡng và mỗi 15 phút cho mô hình AI).

**2) Giải phẫu 6 khối trên sơ đồ — Nhận gì · Làm gì · Nhả gì · Nếu bỏ đi thì chuyện gì xảy ra?**
| Khối | Nhận vào | Xử lý bên trong | Nhả ra | Nếu bỏ khối này đi? |
| --- | --- | --- | --- | --- |
| **01 · Ingestion** | 3 nguồn khác hẳn nhau (Binance WS, Bitcoin UTXO, Injector/PaySim) | Chuẩn hóa về chung 1 khuôn JSON 10 trường, tự reconnect khi rớt mạng | Chuỗi JSON đồng nhất vào Kafka | Phía sau phải tự nối 4 nguồn, rối code và rớt mạng là gãy cả hệ thống |
| **02 · Kafka** | Dòng JSON 10 trường liên tục | Ghi log bền vững theo thứ tự, chia 3–6 làn Partition (cân tải 33%/làn) | Cho phép Speed & HDFS cầm con trỏ Offset riêng đọc độc lập 100% tin | Spark khởi động lại 10s là mất trắng tin; tải tăng 8× sẽ sập thẳng Spark |
| **03 · Decode & Enrich** | Byte JSON thô từ Kafka | Giải mã chặt 10 kiểu, lọc tin hỏng, đổi `event_time` UTC, suy `asset` & `incident_key` | DataFrame sạch 13 cột cho cả 2 nhánh | 1 gói tin lỗi hoặc tràn int32 làm crash cả luồng Spark; lệch tên tài sản giữa 2 nhánh |
| **04 · HDFS & Batch + MLlib** | 100% sự kiện giải mã (30s/file Parquet) | Lưu kho bất biến theo `date/hour`; mỗi 1h thống kê, F1-tuning ngưỡng và train RandomForest/GBT | Báo cáo `batch_view`, ngưỡng `thresholds` (ES), mô hình AI (HDFS) | Mù lịch sử, không tự chỉnh ngưỡng khi giá coin biến động, không có AI & Replay |
| **05 · Speed Layer** | Dòng Kafka + ngưỡng F1 (5m) + mô hình AI (15m) | Chạy song song 5 Spark Streaming queries (4 luật cứng + chấm điểm MLlib + LiveScore) mỗi 10s | Cảnh báo & chỉ số hiệu năng đẩy Bulk upsert sang ES sau ~7–14s | Phải chờ hết 1 giờ mới phát hiện gian lận — mất tính thời gian thực |
| **06 · Serving (ES + UI)** | Kết quả từ cả Speed (tức thời) lẫn Batch (lịch sử) | Đánh chỉ mục 5 Index (`keyword` Doc Values) gom nhóm triệu dòng trong vài ms, chống trùng `_id` | API Dashboard (`:3000`) & Grafana (`:3001`) | Không thể bấm lọc cảnh báo trực tiếp trên HDFS Parquet (tốn 3–10s mỗi cú click) |

**3) Tại sao phải dùng tới 3 kho dữ liệu riêng (Kafka · HDFS · Elasticsearch) thay vì 1 CSDL MySQL?**
- **Kafka (Băng chuyền ngắn hạn):** Tối ưu ghi nối đuôi hàng chục nghìn tin/giây và cho nhiều bộ đọc chạy song song theo Offset — MySQL sẽ bị khóa bảng và nghẽn ngay.
- **HDFS + Parquet (Nhà kho gốc dài hạn, bất biến):** Lưu theo cột + nén Snappy siêu gọn, quét hàng triệu dòng để F1-tuning và train Spark MLlib cực nhanh — làm việc này trên MySQL sẽ làm tê liệt CSDL chính.
- **Elasticsearch (Sổ tra cứu tốc độ web):** Chỉ mục đảo ngược + cột Doc Values giúp Dashboard bấm lọc cảnh báo theo luật/ML và tính KPI trong vài mili-giây — đọc thẳng từ HDFS mất hàng giây không thể làm UI realtime.

---

### 1.2. Kiến trúc Nội bộ Hệ thống: Ai Chạy Ở Đâu, Nói Chuyện Qua Gì?

Trước khi đọc bất kỳ dòng code nào, hãy nắm chắc **3 lát cắt kiến trúc** (vật lý, Spark nội bộ, và lưu trữ):

1. **Bên trong cụm Spark (`spark-master` ↔ `spark-worker` ↔ 3 container job):**
   - Trong `docker-compose.yml`, 3 container `hdfs-sink`, `speed-layer`, `batch-layer` **KHÔNG tự xử lý dữ liệu nặng** — chúng đóng vai trò **Spark Driver** (chứa logic Python điều phối, `LiveScore`, `ThresholdCache`, `ModelCache`, `AlertSink`), gửi kế hoạch truy vấn tới **`spark-master:7077`**.
   - **`spark-worker`** (`4 cores / 3 GB RAM`) mở các **Executor JVM** thực thi song song việc đọc Kafka, giải mã JSON, `groupBy` cửa sổ trượt, `self-join`, và chạy `PipelineModel.transform()` của MLlib.
   - Spark Structured Streaming **KHÔNG xử lý từng bản tin rời rạc** mà chạy theo vòng lặp **Micro-Batch**: cứ mỗi **10 giây** (`speed-layer`) hoặc **30 giây** (`hdfs-sink`), Driver hỏi Kafka dải offset mới (tối đa `50,000` hoặc `200,000` bản ghi), giao cho Executor xử lý song song thành 1 bảng nhỏ, ghi kết quả xuống ES/HDFS, rồi ghi sổ Checkpoint (`offsets/` + `commits/`).
2. **Kiến trúc 3 Kho Lưu trữ (Data Architecture):**
   - **Kafka (`transactions`):** Là băng chuyền bền vững lưu các bản tin theo số thứ tự **Offset (`0, 1, 2...`)** trên 3 (Dev) hoặc 6 (HA/K8s) Partition. `hdfs-sink` và `speed-layer` có **con trỏ offset độc lập** (lưu trong checkpoint HDFS riêng) nên đọc song song cùng 1 luồng mà không bao giờ tranh mất dữ liệu của nhau.
   - **HDFS (`hdfs://namenode:8020`):** Cây thư mục bất biến gồm 4 nhánh chính:
     - `/pigdata/events/date=yyyy-MM-dd/hour=H/*.parquet`: Kho dữ liệu gốc (Master Dataset).
     - `/pigdata/checkpoints/hdfs_sink/` và `/pigdata/checkpoints/speed/{amount,window,relay,ml,traffic}/`: Sổ tay vị trí offset & state phục hồi khi crash.
     - `/pigdata/thresholds/`: Lịch sử kiểm toán biến động ngưỡng F1 theo thời gian.
     - `/pigdata/models/fraud_ml/`: Mô hình Spark MLlib `PipelineModel` mới nhất do Batch Layer xuất ra.
   - **Elasticsearch (`http://elasticsearch:9200` — 5 index):**
     - `alerts` (`_id = alert_id`): Speed Layer ghi (upsert giữ `detected_at`), Dashboard/Grafana đọc.
     - `metrics` (`_id` tự sinh): `traffic_batch` ghi snapshot `LiveScore` + TPS mỗi 10s, Dashboard/Grafana đọc.
     - `realtime_view` (`_id = "{batch_id}:{source}"`): `traffic_batch` ghi lưu lượng theo nguồn, Dashboard đọc.
     - `batch_view` (`_id = "{kind}:{hour}:{key}"`): Batch Layer ghi `hourly_volume`, `rule_eval`, `pattern_rate`, `ml_eval`.
     - `thresholds` (`_id = asset`): Batch Layer ghi đè mỗi 1 giờ, **Speed Layer đọc lại mỗi 5 phút** (vòng phản hồi #1).
3. **Hai vòng phản hồi kín từ Batch về Speed (Closed-Loop Lambda):**
   - **Vòng 1 (mỗi 5 phút = 300s):** `batch/run.py` tối ưu ngưỡng F1 → ES `thresholds` → `ThresholdCache` trong `speed-layer` nạp lại cho luật `amount` và đặc trưng `amount_to_threshold_ratio`.
   - **Vòng 2 (mỗi 15 phút = 900s):** `batch/run.py` huấn luyện `RandomForest` / `GBT` → HDFS `/pigdata/models/fraud_ml` → `ModelCache` trong `speed-layer` nạp lại cho Query thứ 5 (`ml`).

---

### 1.3. Từ điển "Giải ngố" 8 Chi tiết Nhỏ Dễ Làm Mất Gốc

Những thuật ngữ tưởng nhỏ nhưng nếu hiểu bản chất bằng phép tính đơn giản dưới đây, bạn sẽ thấy toàn bộ hệ thống cực kỳ hợp lý:

1. **`5m` trên slide KHÔNG PHẢI `5ms`:** `5m` = **5 phút (`300 giây`)** — là chu kỳ nạp ngưỡng từ ES (`ThresholdCache`) và độ rộng cửa sổ trượt `5m/1m`. Toàn bộ code không có tham số nào là `5ms` (các mốc mili-giây thật chỉ là `0ms` smurfing, `20ms` Kafka `linger_ms`, `50–300ms` burst, `200–800ms` relay).
2. **`p99.5` là gì và vì sao gây đúng ~1,156 cảnh báo giả?** Phân vị `p99.5` là mốc lớn hơn 99.5% giao dịch bình thường — nghĩa là cứ 1,000 giao dịch **hợp lệ 100%** vẫn có **5 giao dịch** (0.5%) vượt ngưỡng! Với `233,239` sự kiện/giờ trong HDFS: $233{,}239 \times 0.5\% \approx 1{,}166$ cảnh báo giả! Vì thế bắt buộc phải chấm F1 trên `[0.99, 0.995, 0.999, 0.9995, 0.9999]` để tự đẩy lên `p99.99` (chỉ còn 0.01% đuôi) trên các cặp thanh khoản lớn.
3. **Tại sao cửa sổ trượt dài `5 phút` mà chỉ `7 giây` đã báo động?** Vì `window_alerts` chạy ở chế độ **`outputMode("update")`**. Cứ mỗi micro-batch 10 giây, Spark cập nhật tổng số giao dịch đang có trong cửa sổ hiện tại; ngay giây thứ 7 khi ví gian lận vừa bắn đủ `15` giao dịch, Spark phát cảnh báo **ngay lập tức** chứ không chờ hết 5 phút (chỉ có `append` mode mới phải chờ đóng cửa sổ 5p + watermark 2p = 7 phút!).
4. **`CV = std / avg <= 0.10` (`smurfing`) hiểu nôm na thế nào?** Ví bình thường gửi các khoản rất khác nhau `[0.01, 5.0, 0.2, 12.0 BTC]` → trung bình `4.3`, độ lệch chuẩn `4.9` → `CV = 4.9 / 4.3 = 1.14` (rất lớn, bỏ qua). Ví `smurfing` cố tình chia đều `[0.088, 0.091, 0.087, 0.090 BTC]` → độ lệch chuẩn `0.0016`, trung bình `0.089` → `CV = 0.018 <= 0.10` → **BẮT NGAY!**
5. **`Broadcast Join` khác gì `Shuffle Join`?** Để ghép bảng ngưỡng (`22 dòng`, ~2 KB) với 100,000 giao dịch trên 4 Executor: `Shuffle Join` phải băm và bắn cả 100,000 giao dịch qua mạng giữa các máy; còn `Broadcast Join` (`F.broadcast(thresholds)`) chỉ copy đúng 2 KB bảng ngưỡng gửi 1 lần xuống RAM từng Executor → **0 byte dữ liệu giao dịch phải đi qua mạng!**
6. **Lưu theo Hàng (JSON) vs Lưu theo Cột (Parquet)?** File JSON lưu từng dòng liền nhau `{event_id, ts, source, sender, receiver, amount...}` → muốn tính trung bình cột `amount`, đĩa phải đọc toàn bộ 100% dung lượng file. Parquet xếp tất cả giá trị `amount` nằm liền kề thành 1 cột riêng → Spark chỉ đọc đúng cột `amount` (**Column Pruning**), đồng thời bỏ qua toàn bộ thư mục ngày cũ (**Partition Pruning**).
7. **Tại sao Precision tính theo Cảnh báo, còn Recall tính theo Vụ việc?** Giả sử có 1 vụ `burst` (20 giao dịch) và 1 vụ `large_amount` (1 giao dịch). Nếu tính Recall theo từng giao dịch, bắt được `burst` nhưng lọt `large_amount` sẽ cho `20/21 = 95.2%` — gây ảo giác cao dù đã bỏ lọt **50% số vụ gian lận**! Tính Recall theo `incident_key` buộc mỗi vụ gian lận đều có trọng số đúng bằng 1 (`1/2 = 50%`).
8. **Rule-Based và Machine Learning (Spark MLlib) khác nhau thế nào?** 4 luật cứng (`streaming/rules.py`) cực kỳ minh bạch và có Precision rất cao (`98.1%`), nhưng dễ bị lách nếu kẻ gian cố tình đi ngay dưới ngưỡng cứng (ví dụ bắn `13` giao dịch thay vì `15`, hay chuyển tiếp `93%` thay vì `95%`). Mô hình **Spark MLlib (`RandomForest`)** học tổ hợp cả **11 đặc trưng hành vi** nên tổng quát hóa bắt trọn cả các vụ cận biên (nâng Recall từ `89.4% → 100%`, F1 `93.5% → 95.8%`)! Chạy song song cả hai (Hybrid) cho kết quả vừa minh bạch vừa phủ kín.

---

### 1.4. Bản đồ Toàn bộ 15 Service trong `docker-compose.yml` (+ Overlay `docker-compose.ha.yml`)

| # | Service | Image / Build | Port ngoài → trong | Giới hạn Tài nguyên | Phụ thuộc (`depends_on`) | Vai trò cụ thể |
|---|---|---|---|---|---|---|
| 1 | `kafka` | `apache/kafka:4.3.1` | `19092 → 19092` (`29092` nội bộ, `9093` KRaft) | Heap `512m` (HA: `384m × 3` brokers) | — | Message Queue KRaft (không ZooKeeper); `healthcheck` gọi `kafka-broker-api-versions.sh` |
| 2 | `kafka-ui` | `ghcr.io/kafbat/kafka-ui` | `8081 → 8080` | nhẹ | `kafka` healthy | Giao diện web kiểm tra topic `transactions`, partition, consumer offset |
| 3 | `ingest-binance` | `ingestion/Dockerfile` | — | Python asyncio (~50 MB) | `kafka` healthy | Đọc 20 cặp `@trade` từ Binance WS → Kafka |
| 4 | `ingest-blockchain` | `ingestion/Dockerfile` | — | Python asyncio (~50 MB) | `kafka` healthy | Đọc `unconfirmed_sub` từ Blockchain WS → fan-out UTXO → Kafka |
| 5 | `ingest-injector` | `ingestion/Dockerfile` | — | Python asyncio (~40 MB) | `kafka` healthy | Sinh 4 mẫu gian lận tốc độ mặc định `4 ev/s` (~2% luồng) → Kafka |
| 6 | `namenode` | `apache/hadoop:3.4.3` | `9870 → 9870` (Web UI), `8020` RPC | Volume `hdfs-name` | — | Quản lý metadata cây thư mục & block HDFS; `healthcheck` chờ `safemode OFF` |
| 7 | `datanode` | `apache/hadoop:3.4.3` | `9866` nội bộ | Volume `hdfs-data` | `namenode` | Lưu các block Parquet vật lý & thư mục checkpoint Spark |
| 8 | `elasticsearch` | `elasticsearch:8.19.25` | `9200 → 9200` | Heap `512m`, Volume `es-data` | — | Lưu 5 index serving (`alerts`, `metrics`, `realtime_view`, `batch_view`, `thresholds`) |
| 9 | `spark-master` | `deploy/spark/Dockerfile` (`apache/spark:4.3.0-python3`) | `8080 → 8080` (Web UI), `7077` RPC | Driver/Master | — | Điều phối tài nguyên cụm Spark Standalone |
| 10 | `spark-worker` | `pigdata-spark` | — | `4 cores`, `3g RAM` (HA thêm `spark-worker-2`: `2c/2g`) | `spark-master` | Chạy các Spark Executor cho 3 job Spark bên dưới |
| 11 | `hdfs-sink` | `pigdata-spark` | — | `spark.cores.max=1`, Driver/Exec `768m` | Kafka + HDFS + ES + Worker | Streaming job: Kafka → HDFS Parquet (`trigger=30s`, `maxOffsets=200k`) |
| 12 | `speed-layer` | `pigdata-spark` | — | `spark.cores.max=2` (HA: `4`), Driver/Exec `768m` | Kafka + HDFS + ES + Worker | Streaming job: 4 queries phát hiện gian lận → Elasticsearch (`trigger=10s`) |
| 13 | `batch-layer` | `pigdata-spark` | — | `spark.cores.max=1`, Driver/Exec `768m` | Kafka + HDFS + ES + Worker | Batch job chạy mỗi 3600s (`--hours 24`): volume, eval, F1-tune ngưỡng |
| 14 | `dashboard` | `serving/Dockerfile` | `3000 → 3000` | Python stdlib (~30 MB) | `elasticsearch` healthy | Web UI tối giản + API `/api/overview`, `/api/health` |
| 15 | `grafana` | `grafana/grafana-oss:11.6.0` | `3001 → 3000` | ~180 MB | `elasticsearch` healthy | Dashboard chuẩn công nghiệp, tự động nạp datasource + JSON dashboard |

> **Để ý sự khít khao tài nguyên trên máy cá nhân 6 GB RAM:** Worker có đúng **`4 cores`** = `hdfs-sink (1 core)` + `speed-layer (2 cores)` + `batch-layer (1 core)`. Nếu không giới hạn `--conf spark.cores.max=...`, Spark Standalone mặc định cho job đầu tiên chiếm sạch cả 4 cores → hai job còn lại bị treo ở trạng thái `WAITING` mãi mãi!

---

### 1.5. Bản đồ Toàn bộ Thư mục & File Mã nguồn

| Thư mục / File | Dòng code | Vai trò chính |
|---|---|---|
| `ingestion/schema.py` | 40 | `@dataclass(frozen=True) Event` 10 trường, validate chặt, `to_json()` / `from_json()` |
| `ingestion/sources/ws.py` | 45 | WebSocket client tự reconnect (backoff 1→30s), xoay mirror, nạp SSL cert macOS |
| `ingestion/sources/binance.py` | 44 | Parse luồng `@trade` 20 cặp USDT (`amount = p * q`, `m → trade_sell`) |
| `ingestion/sources/blockchain.py` | 37 | Parse `utx` Bitcoin, fan-out mỗi output có `addr` thành 1 `Event`, đổi satoshi→BTC |
| `ingestion/sources/injector.py` | 214 | 4 kịch bản gian lận + bộ lập lịch Weighted Deficit/Credit Round-Robin |
| `ingestion/sources/paysim.py` | 41 | Nguồn dự phòng đọc PaySim CSV theo tốc độ `--rate` chống trôi thời gian |
| `ingestion/producer.py` | 67 | `partition_key()`, `ensure_topic()` (race-safe), `EventProducer` (`enable_idempotence=True`) |
| `ingestion/__main__.py` | 48 | Entrypoint CLI `python -m ingestion --source ...` |
| `streaming/schema.py` | 105 | `EVENT_SCHEMA`, `read_kafka()`, `decode()`, `with_event_time()`, `partition_columns()`, `enrich()` |
| `streaming/rules.py` | 228 | 4 luật dùng chung (`amount_alerts`, `window_alerts`, `relay_alerts`, `all_alerts`) + `RuleConfig` |
| `streaming/metrics.py` | 85 | `LiveScore` (thread-safe Lock, alert-level Precision, incident-level Recall, F1, TPS) |
| `streaming/job.py` | 190 | `ThresholdCache` (5m TTL), `AlertSink` (`upsert_only`), `traffic_batch`, 4 streaming queries |
| `batch/hdfs_sink.py` | 54 | Kafka → HDFS Parquet (`partitionBy("date", "hour")`, giữ `kafka_partition/offset/time`) |
| `batch/jobs.py` | 186 | `load_events` (partition pruning), `hourly_volume`, `fit_thresholds` (F1), `evaluate` |
| `batch/run.py` | 95 | Vòng lặp định kỳ mỗi giờ, xuất `batch_view` + `thresholds` lên ES + append lịch sử ngưỡng HDFS |
| `batch/replay.py` | 81 | Đọc lát cắt HDFS → đẩy lại Kafka với `--shift-to-now` và `--multiplier N` |
| `serving/es.py` | 188 | Client ES thuần `urllib`, explicit mappings cho 5 index, Bulk NDJSON + `upsert_only` + retry |
| `serving/dashboard.py` | 327 | `ThreadingHTTPServer`, 5 ES queries/aggregations, fallback `snapshot.json` minh bạch |
| `serving/static/{index.html,styles.css,app.js}` | ~730 | UI tối giản ít chữ, vẽ biểu đồ SVG trực tiếp, 0 lỗi `impeccable detect` |
| `deploy/grafana/...` | — | Auto-provisioning datasource ES + dashboard `pigdata.json` |
| `deploy/k8s/base/*.yaml` | 9 files | Kustomize đa node: Kafka 3b StatefulSet, HDFS 1NN+2DN, Spark 1M+2W+PDB, CronJob Batch |
| `deploy/k8s/operators/*.yaml` | 3 files | CRD chuẩn sản xuất: Strimzi Kafka, Spark Operator, Elastic Cloud on K8s (ECK) |
| `deploy/k8s/setup-k3s.sh` | — | Script cài cụm 3 node K3s + nạp image + `kubectl apply -k` |
| `scripts/benchmark_phase7.py` | — | Thực nghiệm scale 1c→6c, load 1×→8×, crash-recovery checkpoint + sinh biểu đồ SVG/PNG |
| `scripts/chaos_test.py` | — | Kill trực tiếp `spark-worker` hoặc `kafka-broker` trên Docker HA / K8s và đo thời gian hồi phục |
| `scripts/check_layers.py` | — | Kiểm tra sức khỏe đồng bộ 3 tầng: Kafka offsets, HDFS files, 5 ES indices |
| `tests/test_*.py` | 9 files | **62 unit & integration tests** chạy xanh 100% trong ~60 giây |

---

## Phần 2 · Truy vết 2 Gói tin Thật Xuyên suốt từ WebSocket tới Dashboard UI

Khi giảng viên hỏi *"Em hãy mô tả cụ thể một gói tin thật từ lúc mới lấy về cho tới khi hiện lên màn hình dashboard nó biến đổi những gì?"*, hãy bám theo đúng 2 chuỗi ví dụ dưới đây.

### 2.1. Ví dụ 1 — Một lệnh khớp Binance thật (`BTCUSDT`) đi vào HDFS & Speed Layer

**Bước 1 · Gói tin JSON thô nhận từ `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/...`:**
```json
{
  "stream": "btcusdt@trade",
  "data": {
    "e": "trade",
    "E": 1763000100125,
    "s": "BTCUSDT",
    "t": 4182930142,
    "p": "91250.50",
    "q": "2.40000",
    "T": 1763000100120,
    "m": true
  }
}
```
*Giải thích các ký hiệu của Binance:* `e` = loại sự kiện (`trade`), `s` = mã cặp, `t` = trade ID duy nhất trên cặp đó, `p` = giá khớp, `q` = khối lượng BTC, `T` = thời điểm khớp lệnh (epoch ms), `m = true` nghĩa là **người mua là market maker** (đặt lệnh chờ sẵn trên sổ lệnh) → **người chủ động khớp lệnh là người bán** → `type = "trade_sell"`.

**Bước 2 · Sau `ingestion/sources/binance.py:parse()` → đối tượng `Event` (10 trường chuẩn):**
```json
{"event_id":"binance:BTCUSDT:4182930142","timestamp":1763000100120,"source":"binance","sender":"BTCUSDT","receiver":"BTCUSDT","amount":219001.2,"price":91250.5,"type":"trade_sell","is_injected":false,"fraud_pattern":null}
```
*(Chú ý `amount = 91250.50 × 2.4 = 219,001.2 USDT`; JSON nén không khoảng trắng nhờ `separators=(",", ":")`.)*

**Bước 3 · Đẩy lên Kafka (`ingestion/producer.py:EventProducer.send()`):**
- `topic`: `"transactions"`
- `key`: `b"binance:BTCUSDT:4182930142"` *(dùng `event_id` vì `source == "binance"`!)*
- `partition`: `murmur2(key) % 3` → ví dụ rơi vào **Partition 1**, nhận **Offset 184,920**, broker đóng dấu `kafka_time`.

**Bước 4 · Spark đọc Kafka & đi qua `streaming/schema.py:decode() + enrich()`:**
Từ 1 dòng binary Kafka `(key, value, topic, partition, offset, timestamp)`, Spark tạo ra **15 cột**:
- 10 cột gốc từ `EVENT_SCHEMA` (`event_id`, `timestamp`, `source`, `sender`, `receiver`, `amount`, `price`, `type`, `is_injected`, `fraud_pattern`).
- `event_time`: `2025-11-13 02:15:00.120 UTC` *(từ `F.timestamp_millis(timestamp)`).*
- `asset`: `"BTCUSDT"` *(vì `price` không null → lấy `sender`).*
- `incident_key`: `null` *(vì `is_injected == false`).*
- Riêng nhánh **`hdfs_sink`** giữ thêm 3 cột `kafka_partition=1`, `kafka_offset=184920`, `kafka_time` và tạo thêm 2 cột phân vùng `date="2025-11-13"`, `hour=2` (UTC).

**Bước 5 · Ghi xuống HDFS Parquet (`batch/hdfs_sink.py`):**
```text
hdfs://namenode:8020/pigdata/events/
└── date=2025-11-13/
    └── hour=2/
        └── part-00001-8f3c...c000.snappy.parquet
```
*(Cột `date` và `hour` nằm ngay trên tên thư mục, không bị lưu lặp trong nội dung file Parquet.)*

**Bước 6 · Đi qua `amount_alerts()` trong Speed Layer:**
- `amount_batch` lấy bảng ngưỡng từ `ThresholdCache` → `BTCUSDT` có ngưỡng F1-tuned (ví dụ `$12,654` hoặc mặc định `$50,000`).
- Vì `219,001.2 > 12,654` → **bắt cảnh báo `amount`**, sinh `alert_id = sha1("amount|binance:BTCUSDT:4182930142")`.
- Vì `is_injected = false` → `n_injected = 0` → `is_true_positive = false` (tính là **1 FP** trong `LiveScore` vì đây là lệnh cá voi thật chứ không phải gian lận tiêm).

---

### 2.2. Ví dụ 2 — Một vụ tấn công `burst` (20 giao dịch) từ Fraud Injector tới màn hình Dashboard

**Bước 1 · `ingestion/sources/injector.py:burst()` sinh 20 `Event` cho cùng 1 ví gửi:**
- Ví gửi: `bc1q9sxd...h3a5k`
- 20 ví nhận khác nhau, giãn cách thời gian ngẫu nhiên `50–300 ms` (tổng thời lượng ~3.5 giây), số tiền mỗi lệnh `0.05–0.8 BTC`.
- `event_id`: `"injector:burst:a1b2c3d4e5f6:0"` đến `"injector:burst:a1b2c3d4e5f6:19"`.
- `is_injected = true`, `fraud_pattern = "burst"`.

**Bước 2 · Kafka routing (`partition_key`):**
- Vì `source == "injector"` (không phải `binance`) → `key = b"bc1q9sxd...h3a5k"` (dùng `sender`).
- Cả 20 bản ghi có **cùng 1 key** → Kafka đẩy **toàn bộ 20 sự kiện vào cùng 1 Partition**, bảo toàn tuyệt đối thứ tự thời gian!

**Bước 3 · Spark `enrich()`:**
- `asset = "BTC"` *(vì `price` là `null` và `source != "paysim"`).*
- `incident_key = "injector:burst:a1b2c3d4e5f6"` *(cắt bỏ `:0..:19` bằng regex → gom 20 giao dịch về đúng **1 vụ việc** để tính Recall!).*

**Bước 4 · Spark `window_alerts()` (`outputMode="update"`, watermark `2 minutes`):**
- Cửa sổ trượt `5 minutes`, bước trượt `1 minute` → chuỗi sự kiện dài 3.5 giây nằm trong **5 cửa sổ chồng lấn** (`[02:01,02:06)`, `[02:02,02:07)`, `[02:03,02:08)`, `[02:04,02:09)`, `[02:05,02:10)`).
- Tại micro-batch đầu tiên khi đủ `n_events = 18 >= 15` và `n_times = 18 >= 5` → thỏa `is_burst == True`!
- Cả 5 cửa sổ đều tính ra cùng `first_event_ms = 1763000150000` → cùng một khóa băm:
  `alert_id = sha1("burst|bc1q9sxd...h3a5k|1763000150000") = "7d4a9e..."`
- Kết quả có `n_injected = 18`, `n_events = 18` → `is_true_positive = true` (`18 > 0` và `36 >= 18`).

**Bước 5 · `AlertSink.write()` đẩy 2 dòng NDJSON lên Elasticsearch `/_bulk`:**
```json
{"update":{"_index":"alerts","_id":"7d4a9e..."}}
{"doc":{"alert_id":"7d4a9e...","rule":"burst","entity":"bc1q9sxd...h3a5k","sources":["injector"],"n_events":20,"n_injected":20,"amount_total":8.42,"max_amount":0.74,"threshold":null,"is_true_positive":true,"incident_keys":["injector:burst:a1b2c3d4e5f6"],"fraud_patterns":["burst"]},"upsert":{"alert_id":"7d4a9e...","rule":"burst","entity":"bc1q9sxd...h3a5k","detected_at":1763000157100,"latency_ms":7100,"n_events":20,"n_injected":20,"amount_total":8.42,"is_true_positive":true}}
```
*Nhìn kỹ cơ chế kỳ diệu ở đây:*
- Lần ghi đầu tiên (lúc mới nhận 18/20 giao dịch): ES chưa có `_id = "7d4a9e..."` → thực thi khối `"upsert"`, lưu `detected_at = 1763000157100` và `latency_ms = 7100` (7.1 giây).
- 10 giây sau, nhận nốt 2 giao dịch còn lại (20/20) hoặc cửa sổ trượt tiếp theo phát ra cùng `alert_id`: ES thấy `_id` đã tồn tại → chỉ thực thi khối `"doc"` (cập nhật `n_events = 20`, `amount_total = 8.42`), **tuyệt đối giữ nguyên `detected_at` và `latency_ms = 7.1s` của lần phát hiện đầu tiên!**

**Bước 6 · `LiveScore` + `traffic_batch` ghi vào ES `metrics` & `realtime_view`:**
- `LiveScore.observe_alerts()` thêm `"7d4a9e..."` vào `_alert_label` (TP + 1) và thêm `"injector:burst:a1b2c3d4e5f6"` vào `_detected`.
- `traffic_batch()` tổng hợp theo `source` → ghi ES `realtime_view`, gọi `score.observe_traffic()` thêm `"injector:burst:a1b2c3d4e5f6"` vào `_incidents` → ghi snapshot `Precision / Recall / F1 / TPS` vào ES `metrics`.

**Bước 7 · Dashboard UI (`serving/dashboard.py` → `serving/static/app.js`):**
- Trình duyệt gọi `GET /api/overview?window=1h&rule=all` mỗi 10s (hoặc khi bấm Refresh/Filter).
- Backend chạy 5 query ES (`metrics`, `alerts` + 3 aggs, `batch_view`, `realtime_view`, `thresholds`), trả về 1 JSON gọn.
- Frontend cập nhật:
  - 4 thẻ KPI: `Throughput`, `Alerts (TP · FP)`, `Precision (Recall)`, `F1 score (p50 latency)`.
  - Biểu đồ SVG `Throughput` / `Live accuracy` (Precision nét liền + Recall nét đứt).
  - Bảng `Top addresses` (ví `bc1q9sxd...h3a5k` nổi lên đầu với thanh ngang tỷ lệ).
  - Bảng `Latest alerts` (hiện hàng `02:05:58 | burst | bc1q9sxd...h3a5k | 8.42 BTC | 7.1s | TP`).
  - Cột `Rules` (Precision & p50 theo từng luật) và `Thresholds` (ngưỡng Batch F1 đang áp dụng).

---

## Phần 3 · Giải phẫu Chi tiết Từng Tầng & Từng File Mã nguồn

### 3.1. Tầng Ingestion & Fraud Injector (`ingestion/`)

#### A. Hợp đồng dữ liệu bất biến (`ingestion/schema.py`, dòng 1–40)
- `SOURCES = ("binance", "blockchain", "paysim", "injector")` (dòng 7).
- `@dataclass(frozen=True) class Event` (dòng 10–21):
  - **Tại sao `frozen=True`?** Bảo đảm đối tượng sự kiện là **immutable (bất biến)** ngay sau khi parse — không một tầng trung gian nào vô tình sửa `amount` hay `timestamp` trước khi gửi Kafka.
  - **Chi tiết phòng thủ trong `__post_init__` (dòng 23–29):**
    - `if not isinstance(self.timestamp, int) or isinstance(self.timestamp, bool)`: Trong Python, `bool` là lớp con của `int` nên `isinstance(True, int) == True`! Nếu không chặn thêm `isinstance(..., bool)`, giá trị `timestamp=True` sẽ lọt qua và biến thành mốc `1970-01-01 00:00:00.001`!
    - Chặn chuỗi rỗng cho `event_id`, `sender`, `receiver`.
  - **`to_json()` (dòng 31–32):** `separators=(",", ":")` bỏ hết khoảng trắng thừa sau dấu phẩy và hai chấm, giảm ~12–15% kích thước payload truyền qua Kafka và lưu xuống HDFS.
  - **`from_json()` (dòng 35–40):** kiểm tra `set(obj) != expected` (symmetric difference `^`) — phát hiện ngay cả trường bị thiếu lẫn trường thừa rác (schema drift).

#### B. WebSocket chịu lỗi (`ingestion/sources/ws.py`, dòng 1–45)
- `_ssl_context()` (dòng 18–22): Trên macOS, bản Python cài từ `python.org` thường không có bundle chứng chỉ gốc (`ctx.get_ca_certs()` rỗng → lỗi `CERTIFICATE_VERIFY_FAILED`). Hàm tự kiểm tra và nạp `/etc/ssl/cert.pem` của hệ điều hành.
- `messages(urls, subscribe)` (dòng 25–45):
  - Kết nối với `open_timeout=10`, `ping_interval=20` (tự gửi ping giữ kết nối sống, phát hiện kết nối "chết lặng" half-open TCP), `max_size=2**22` (4 MB — đủ chứa cả giao dịch Bitcoin siêu lớn nhiều trăm output).
  - Xoay vòng danh sách mirror theo `urls[attempt % len(urls)]`.
  - Bắt đúng bộ ngoại lệ mạng `(OSError, asyncio.TimeoutError, websockets.WebSocketException)` — không nuốt lỗi lập trình (`KeyError`, `TypeError`).
  - **Exponential backoff:** `1s → 2s → 4s → 8s → 16s → max 30s` (`MAX_BACKOFF = 30.0`), tránh tấn công DDoS ngược lên sàn khi mạng sập; ngay khi kết nối thành công lại thì reset `backoff = 1.0`.

#### C. 4 Bộ thu thập & Parser thuần (`binance.py`, `blockchain.py`, `injector.py`, `paysim.py`)
> **Thiết kế Pure Function (Tách Parse khỏi I/O):** Mỗi nguồn đều có hàm `parse(raw) -> list[Event]` thuần túy không chạm mạng/ổ đĩa, và hàm `stream()` bất đồng bộ gọi `ws.messages()`. Nhờ vậy toàn bộ parser được unit test bằng fixture thật (`tests/test_parsers.py`) trong vài mili-giây không cần Internet.

1. **`binance.py` (dòng 1–44):**
   - 20 cặp thanh khoản cao (`btcusdt`, `ethusdt`, `bnbusdt`, `solusdt`, `xrpusdt`, `dogeusdt`, `adausdt`, `trxusdt`, `avaxusdt`, `linkusdt`, `ltcusdt`, `suiusdt`, `nearusdt`, `uniusdt`, `aaveusdt`, `zecusdt`, `pepeusdt`, `wldusdt`, `enausdt`, `taousdt`).
   - 2 mirror dự phòng: `wss://stream.binance.com:9443` và `wss://data-stream.binance.vision` (nếu một cụm bị chặn IP hoặc bảo trì, `ws.py` tự xoay sang cụm còn lại).
   - Quy đổi giá trị giao dịch về **USDT notional**: `amount = float(p) * float(q)` để so sánh cùng đơn vị giữa các đồng có giá $0.0000095 (`PEPE`) và $91,000 (`BTC`).
   - `sender = receiver = symbol` vì luồng công khai không tiết lộ danh tính người mua/bán.

2. **`blockchain.py` (dòng 1–37):**
   - Đăng ký `{"op": "unconfirmed_sub"}` tới `wss://ws.blockchain.info/inv`.
   - **Cơ chế UTXO của Bitcoin:** Khác với tài khoản ngân hàng (1 người gửi → 1 người nhận), mỗi giao dịch Bitcoin tiêu nhiều đầu vào (`inputs`) và sinh ra nhiều đầu ra (`out`: trả cho người nhận + trả tiền thừa về chính ví gửi + có thể có `OP_RETURN` chứa metadata không có địa chỉ).
   - Hàm `parse` lấy địa chỉ đầu tiên khác null trong `tx["inputs"]` làm `sender` (bỏ qua giao dịch coinbase đào block vì không có `prev_out.addr`).
   - **Fan-out:** Mỗi đầu ra có `out.get("addr")` tạo **1 `Event` riêng** với `event_id = f"blockchain:{tx['hash']}:{out['n']}"`, `timestamp = int(tx["time"]) * 1000` (vì Blockchain.info trả về giây, phải nhân 1000 thành ms!), `amount = out["value"] / 1e8` (1 BTC = $10^8$ satoshi).

3. **`injector.py` (dòng 1–214) — Bộ tiêm gian lận & Toán học Lập lịch Tín chỉ:**
   - **Vấn đề cốt lõi:** 4 kịch bản gian lận có **số sự kiện trung bình mỗi vụ việc (`avg_events`) rất chênh lệch**:
     - `large_amount`: `1` sự kiện / vụ (mục tiêu `25%` tổng sự kiện gian lận)
     - `burst`: `20` sự kiện / vụ (15–25 giao dịch, mục tiêu `35%`)
     - `smurfing`: `10` sự kiện / vụ (8–12 giao dịch, mục tiêu `25%`)
     - `rapid_relay`: `5` sự kiện / vụ (4–6 chặng, mục tiêu `15%`)
   - **Nếu chọn ngẫu nhiên đều 25% cho mỗi kịch bản:** Tỷ lệ sự kiện sẽ bị méo nghiêm trọng (`burst` chiếm $20 / (1+20+10+5) = 55.6\%$, còn `large_amount` chỉ có $1 / 36 = 2.8\%$!).
   - **Giải pháp toán học (`PatternSpec.incident_weight = event_share / avg_events`, dòng 47–48):**
     - Trọng số thô:
       - $w_{\text{large}} = 0.25 / 1 = 0.2500$
       - $w_{\text{burst}} = 0.35 / 20 = 0.0175$
       - $w_{\text{smurf}} = 0.25 / 10 = 0.0250$
       - $w_{\text{relay}} = 0.15 / 5 = 0.0300$
       - Tổng $W = 0.3225$
     - Xác suất chọn mỗi vụ việc sau chuẩn hóa: `large_amount = 77.52%`, `rapid_relay = 9.30%`, `smurfing = 7.75%`, `burst = 5.43%`.
     - Kiểm tra ngược tỷ trọng sự kiện kỳ vọng:
       - `burst`: $0.0543 \times 20 / 3.1008 = 35.0\%$ — **chính xác tuyệt đối!**
   - **Tại sao dùng Deficit/Credit Round-Robin (dòng 206–211) thay vì `rng.choices()`?**
     - Với random độc lập (`rng.choices`), trong cửa sổ demo ngắn 2–5 phút có thể xui xẻo không sinh ra vụ `burst` nào (vì xác suất mỗi lần rút chỉ 5.4%).
     - Thuật toán cộng dồn tín chỉ (`credits[name] += weights[name]`, chọn kịch bản có `credits` lớn nhất rồi trừ `1.0`) bảo đảm các mẫu xuất hiện **đều đặn, phương sai cực thấp** ngay cả trong vài chục giây demo!
   - **Điều tốc (`dòng 214`):** `await asyncio.sleep(len(events) / rate)` — nếu 1 vụ `burst` vừa phát 20 sự kiện ở `--rate 4`, injector ngủ `20 / 4 = 5.0` giây, giữ đúng tốc độ trung bình `4 ev/s` (~2% khi Binance + Blockchain ~200 ev/s).
   - **Sinh ví giống thật (`_wallet`, dòng 55–56):** Chuẩn Bech32 Bitcoin (`bc1q` + 38 ký tự từ bảng `BECH32_CHARS`), cùng `_incident_id` 48-bit hex (`012x`) tránh đụng độ giữa các vụ.

4. **`paysim.py` (dòng 1–41):**
   - Đọc file CSV PaySim (`data/paysim_sample.csv`), đổi `step` (số giờ kể từ đầu mô phỏng) thành `start_ms + step * 3_600_000`, gán `is_injected = (row["isFraud"] == "1")`, `fraud_pattern = "paysim_fraud"`.
   - Điều tốc bằng **`next_at += 1.0 / rate`** dùng **`time.monotonic()`** (không dùng `time.sleep(interval)` đơn giản vì thời gian CPU parse/send sẽ cộng dồn gây trôi tốc độ, và `monotonic` không bị nhảy khi đồng hồ hệ thống đồng bộ NTP!).

#### D. Kafka Producer (`ingestion/producer.py`, dòng 1–67 & `ingestion/__main__.py`, dòng 1–48)
- `ensure_topic()` (dòng 24–44): Gọi `admin.list_topics()` trước; nếu chưa có topic `transactions`, tạo với `KAFKA_PARTITIONS` (mặc định `3`, HA/K8s là `6`) và `KAFKA_REPLICATION_FACTOR` (mặc định `1`, HA/K8s là `2`). Bắt `TopicAlreadyExistsError.errno` để 3 container producer khởi động đồng thời không làm chết nhau (idempotent topic bootstrap).
- `EventProducer` (dòng 47–67):
  - `enable_idempotence=True`: Tự động buộc `acks="all"` và gắn cặp `(ProducerId, SequenceNumber)` theo từng partition — khi mạng chập chờn gây retry, broker tự loại bỏ bản ghi trùng.
  - `linger_ms=20`: Gom các bản ghi trong 20 ms thành một batch mạng duy nhất, giảm mạnh số gói TCP gửi tới Kafka mà chỉ tăng độ trễ tối đa 20 ms.
  - `partition_key(event)` (dòng 20–21):
    ```python
    return (event.event_id if event.source == "binance" else event.sender).encode()
    ```
    *Kết quả đo thực tế trên 3 partition:* `P0 = 34.1%`, `P1 = 32.5%`, `P2 = 33.4%` (cân bằng gần tuyệt đối!).

---

### 3.2. Tầng Message Queue — Apache Kafka 4.3 KRaft & Định lý CAP

> **Lý thuyết Big Data giảng viên rất hay xoáy vào tầng này:**

1. **Cấu trúc lưu trữ của Kafka:**
   - Topic `transactions` chia thành **3 (Dev) hoặc 6 (HA/K8s) Partition**.
   - Mỗi Partition là một **append-only immutable commit log** (chỉ ghi nối đuôi, đọc tuần tự trên đĩa — tận dụng OS Page Cache & Zero-Copy `sendfile()` nên cực nhanh).
   - Mỗi bản ghi trong 1 partition có một số thứ tự tăng dần duy nhất gọi là **Offset** (`0, 1, 2, ...`). Kafka **chỉ đảm bảo thứ tự trong cùng 1 partition**, không đảm bảo thứ tự toàn cục giữa các partition — đó là lý do bắt buộc băm theo `sender` cho các nguồn ví (`blockchain`, `injector`, `paysim`)!
2. **Tại sao `hdfs-sink` và `speed-layer` cùng đọc 1 topic mà không "giành" mất tin của nhau?**
   - Trong Kafka, mỗi nhóm tiêu thụ độc lập theo dõi con trỏ offset riêng của mình (với Spark Structured Streaming, Spark tự quản lý và lưu offset vào **HDFS Checkpoint** riêng cho từng query: `/pigdata/checkpoints/hdfs_sink` và `/pigdata/checkpoints/speed/{amount,window,relay,traffic}`).
   - Do đó cả 2 tầng (và thậm chí 4 query bên trong Speed Layer) cùng nhận **100% bản sao đầy đủ của luồng `transactions`**, đọc ở tốc độ độc lập (`hdfs-sink` mỗi 30s, `speed-layer` mỗi 10s).
3. **KRaft (Kafka Raft) — Vì sao không có ZooKeeper?**
   - Từ Apache Kafka 4.0+, ZooKeeper bị gỡ bỏ hoàn toàn.
   - Các broker kiêm vai trò controller (`KAFKA_PROCESS_ROLES: broker,controller`) đồng thuận metadata cụm trực tiếp qua thuật toán **Raft** trên cổng `9093` (`KAFKA_CONTROLLER_QUORUM_VOTERS`).
   - Để Raft chịu được `f` node chết mà vẫn đạt đa số (Quorum), cần tối thiểu **`2f + 1` controller**: cụm **3 broker** chịu chết **1 broker** (còn 2/3 > 50%). Nếu chết 2/3 broker thì mất quorum, cụm dừng bầu leader để tránh split-brain!
4. **Điểm phân tích cực sâu (Định lý CAP) — `RF=2, min.insync.replicas=2` vs `RF=3, min.insync.replicas=2`:**
   - Trong `docker-compose.ha.yml` và `deploy/k8s/base/kafka.yaml`, hệ thống đặt `KAFKA_DEFAULT_REPLICATION_FACTOR=2` và `KAFKA_MIN_INSYNC_REPLICAS=2`, đồng thời producer bật `enable_idempotence=True` (tức `acks=all`).
   - **Chuyện gì xảy ra khi 1 broker chết?**
     - Với các partition mà bản sao nằm trên 2 broker còn sống: vẫn đủ `ISR=2 >= 2` → đọc/ghi bình thường, 0 gián đoạn.
     - Với các partition có 1 bản sao nằm trên broker vừa chết: chỉ còn `ISR=1 < min.insync.replicas=2` → **bên đọc (Consumer/Spark) vẫn đọc bình thường từ bản sao sống (0 mất dữ liệu đã commit!)**, còn **bên ghi (Producer)** sẽ tạm nhận lỗi `NotEnoughReplicasException` và retry cho tới khi broker quay lại. Đây là lựa chọn **ưu tiên Tính nhất quán / Chống mất dữ liệu (CP trong CAP)**.
     - **Nếu giảng viên hỏi "Làm sao vừa không mất dữ liệu vừa KHÔNG gián đoạn ghi khi 1 broker chết?"** → Trả lời ngay: *"Trên cụm 3 broker chỉ cần đổi biến môi trường `KAFKA_REPLICATION_FACTOR=3` (giữ nguyên `min.insync.replicas=2`). Khi đó mất 1 broker vẫn còn 2 bản sao in-sync (`ISR = 2 >= 2`), vừa ghi liên tục không gián đoạn, vừa đảm bảo không bao giờ mất bản tin đã ACK!"*
5. **Tại sao trong `docker-compose.yml` có tới 3 Listener (`INTERNAL`, `EXTERNAL`, `CONTROLLER`)?**
   - `CONTROLLER://:9093`: Giao tiếp nội bộ Raft giữa các broker/controller.
   - `INTERNAL://kafka:29092`: Cho các container chạy cùng Docker network (`ingest-*`, `hdfs-sink`, `speed-layer`, `kafka-ui`) gọi nhau bằng tên DNS `kafka`.
   - `EXTERNAL://localhost:19092`: Cho script chạy trên máy host (Mac/Windows, ví dụ `scripts/demo_inspect.py`) kết nối vào. Nếu không tách `ADVERTISED_LISTENERS`, Kafka sẽ trả về địa chỉ `kafka:29092` cho máy host khiến máy host báo lỗi không phân giải được tên miền `kafka`!

---

### 3.3. Tầng Speed Layer — Spark Structured Streaming, Watermark & 4 Luật (`streaming/`)

#### A. Giải mã & Làm giàu (`streaming/schema.py`, dòng 1–105)
- `read_kafka()` (dòng 35–51):
  - `.option("failOnDataLoss", "false")`: Nếu Kafka tự xóa segment cũ theo chính sách retention (mặc định 7 ngày) trong lúc job tắt lâu ngày, Spark ghi cảnh báo và nhảy tới offset mới nhất thay vì crash vĩnh viễn.
  - `.option("maxOffsetsPerTrigger", ...)`: **`50,000`** ở `speed-layer` và **`200,000`** ở `hdfs-sink`. Đây là **van điều áp (rate limiter)** cực kỳ quan trọng: nếu job tắt 2 tiếng rồi bật lại (Kafka tồn 1 triệu tin), Spark sẽ tiêu hóa từng nhịp 50k tin thay vì nuốt gọn 1 triệu tin trong 1 batch gây **OutOfMemory (OOM)**!
- `decode()` (dòng 54–66):
  - `F.from_json(F.col("value").cast("string"), EVENT_SCHEMA)`: Bản ghi hỏng JSON sẽ trả về `null` thay vì làm sập toàn bộ job, rồi bị lọc sạch bằng `.where(F.col("event_id").isNotNull() & F.col("timestamp").isNotNull())`.
  - `with_event_time()`: Dùng **`F.timestamp_millis(F.col("timestamp"))`** thay vì chia 1000 rồi `.cast("timestamp")` — đây là hàm chuẩn tránh lỗi tràn số/ép kiểu trong **Spark 4.x ANSI mode**.
- `enrich()` (dòng 80–105):
  - **`asset`**: `price IS NOT NULL` → `sender` (cặp USDT, ví dụ `ETHUSDT`); `source == "paysim"` → `"PAYSIM"`; còn lại → `"BTC"`.
  - **`incident_key`**: Chỉ khác `null` khi `is_injected == true`. Với `injector`, cắt tiền tố `injector:<pattern>:<incident_id>` bằng `F.regexp_extract(..., r"^(injector:[^:]+:[^:]+)", 1)` để gom 20 sự kiện của 1 vụ `burst` thành 1 khóa vụ việc duy nhất.

#### B. Giải phẫu Line-by-Line 4 Luật Phát hiện (`streaming/rules.py`, dòng 1–228)

Tất cả 4 luật đều xuất chung **17 cột chuẩn (`ALERT_COLUMNS`, dòng 30–48)** và đi qua `_finalize()` (dòng 69–74):
- `alert_id = sha1(concat_ws("|", rule, *key))` → định danh tất định (deterministic), dùng làm `_id` khi upsert vào Elasticsearch.
- `is_true_positive = (n_injected > 0) & (n_injected * 2 >= n_events)` → cảnh báo là đúng khi **tối thiểu 50% sự kiện bên trong là gian lận tiêm**. *(Tại sao không cần 100%? Vì trong 1 cửa sổ 5 phút, nếu một ví gian lận vô tình lẫn 1 giao dịch bình thường với 19 giao dịch `burst`, 19/20 = 95% vẫn rõ ràng là cảnh báo đúng!)*

1. **Luật 1 — `amount_alerts` (dòng 84–112):**
   - **Cơ chế:** `events.join(F.broadcast(thresholds), "asset", "left")` → `coalesce(threshold, fallback)` → `where(amount > threshold)`.
   - **Tối ưu hiệu năng Spark:** Bảng `thresholds` chỉ có ~22 dòng (~2 KB) → bọc `F.broadcast()` ép Spark chạy **BroadcastHashJoin** (gửi bản sao bảng ngưỡng tới RAM từng executor), **hoàn toàn KHÔNG xảy ra Shuffle mạng**!
   - **Fallback an toàn:** Nếu xuất hiện 1 cặp giao dịch mới chưa có trong bảng ngưỡng ES (hoặc Batch Layer chưa chạy lần đầu), `DEFAULT_THRESHOLDS` cấp sẵn `BTC = 20.0`, `PAYSIM = 1_000_000.0`, và mọi trade có `price != null` dùng `DEFAULT_TRADE_THRESHOLD = 50_000.0 USDT`.
   - **Khóa cảnh báo:** `sha1("amount|" + event_id)`.

2. **Luật 2 & 3 — `window_alerts` (`burst` + `smurfing`, dòng 115–170):**
   - **Lọc đầu vào:** Chỉ áp dụng cho `type == "transfer"` (loại lệnh sàn Binance vì Binance không có ví người dùng, `sender == "BTCUSDT"` nên 1 phút có hàng nghìn lệnh là chuyện bình thường!).
   - **Nhóm cửa sổ:** `groupBy(F.window("event_time", "5 minutes", "1 minute"), F.col("sender"))`.
   - **Giải thích từng hàm tổng hợp PySpark (rất hay bị hỏi!):**
     - `F.count(F.lit(1))` → `n_events`: tổng số giao dịch gửi đi trong 5 phút.
     - `F.approx_count_distinct("receiver")` → `n_receivers` và `F.approx_count_distinct("timestamp")` → `n_times`: **Tại sao dùng `approx_count_distinct` mà không phải `countDistinct`?** Trong Spark Structured Streaming, exact `countDistinct` không được hỗ trợ trên streaming aggregation vì phải lưu toàn bộ tập giá trị vào State Store gây phình RAM không kiểm soát; `approx_count_distinct` dùng thuật toán **HyperLogLog++** tốn bộ nhớ hằng số O(1) (~vài KB) với sai số mặc định <5%!
     - `F.stddev_pop("amount")` → `std_amount`: **Tại sao dùng `stddev_pop` (tổng thể, chia $N$) thay vì `stddev_samp` (mẫu, chia $N-1$)?** Vì khi 1 nhóm mới có 1 phần tử, `stddev_samp` trả về `null`/`NaN` còn `stddev_pop` trả về `0.0` gọn gàng.
     - `F.slice(F.collect_list("event_id"), 1, 50)` → giới hạn tối đa 50 `event_id` trên mỗi cảnh báo, chặn phình tài liệu ES nếu một ví spam 10,000 lệnh.
   - **Điều kiện toán học:**
     - `burst`: `(n_events >= 15) & (n_times >= 5)` → điều kiện `n_times >= 5` cực kỳ tinh tế để **loại trừ các giao dịch rút tiền hàng loạt của sàn Bitcoin** (1 giao dịch UTXO có 30–100 output nhưng tất cả đều cùng 1 timestamp → `n_times == 1 < 5` → không báo nhầm!).
     - `smurfing`: `(n_receivers >= 8) & (cv <= 0.10)` với `cv = when(avg_amount > 0, std_amount / avg_amount)` → chặn chia cho `0` khi gặp giao dịch "bụi" 0 BTC (`OP_RETURN`/dust). Dùng hệ số biến thiên **không thứ nguyên** `CV = σ / μ` nên đúng ở mọi đơn vị tiền tệ!
   - **Vì sao dùng `F.explode(rules)` (dòng 145–149)?** Nếu 1 ví đồng thời thỏa cả `burst` và `smurfing`, mảng `rules = ["burst", "smurfing"]` bung ra 2 hàng cảnh báo riêng biệt cho 2 luật, không bị sót luật nào.
   - **Chống trùng 5 cửa sổ trượt chồng lấn (dòng 168–169):** Khóa cảnh báo là `sha1(rule | sender | first_event_ms)` — **cố tình bỏ `window_start`**! Cả 5 cửa sổ `[00:00,00:05)`, `[00:01,00:06)`... chứa cùng 1 vụ tấn công đều có chung `first_event_ms` → tạo ra đúng **1 `alert_id` duy nhất**.

3. **Luật 4 — `relay_alerts` (`rapid_relay`, dòng 177–219):**
   - **Lọc tiền xử lý (dòng 182):** `where((type == "transfer") & (sender != receiver))` → loại bỏ ngay **~37% đầu ra Bitcoin là tiền thừa trả về chính ví gửi** (change output), nếu không `a_receiver == b_sender` sẽ tự khớp với chính ví gửi gây bão cảnh báo giả!
   - **Tự nối luồng-với-luồng (Stream-Stream Self-Join, dòng 183–197):**
     - Đặt 2 bí danh `a` (chặng trước: `W0 → W1`) và `b` (chặng sau: `W1 → W2`).
     - Gắn watermark `2 minutes` cho **cả hai vế `a_event_time` và `b_event_time`**.
     - 7 điều kiện nối:
       1. `a_receiver == b_sender` (tiền vào ví trung gian rồi đi ra khỏi chính ví đó).
       2. `a_event_id != b_event_id` (không tự ghép với chính nó).
       3. `b_event_time >= a_event_time` (chặng sau xảy ra sau hoặc cùng lúc chặng trước).
       4. `b_event_time <= a_event_time + INTERVAL 60 SECONDS` (ràng buộc khoảng thời gian — **điều kiện bắt buộc để Spark biết lúc nào được dọn State Store!**).
       5. `b_amount <= a_amount` (không gửi đi nhiều hơn số vừa nhận).
       6. `b_amount >= a_amount * 0.95` (giữ lại ít nhất 95% số tiền, cho phép hao hụt tối đa 5% phí mạng).
       7. `b_receiver != a_sender` (chặn giao dịch qua-lại ping-pong giữa 2 ví).
   - **Đầu ra:** Một chuỗi rửa tiền 5 chặng `W0→W1→W2→W3→W4→W5` sinh ra `5 - 1 = 4` cặp cảnh báo (`entity = b_sender`, chính là ví trung gian chuyển tiếp tiền), khóa `sha1("relay|" + a_event_id + "|" + b_event_id)`.

#### C. Chấm điểm Trực tuyến (`streaming/metrics.py`, dòng 1–85)
- **Thread-safety:** 4 streaming queries trong `streaming/job.py` chạy song song trên 4 thread khác nhau trong cùng Spark Driver → mọi thao tác đọc/ghi trong `LiveScore` đều bọc trong `with self._lock:` (`threading.Lock`).
- **Tại sao Precision tính ở mức Cảnh báo (Alert-level), còn Recall tính ở mức Vụ việc (Incident-level)?**
  - Giả sử trong 1 phút Injector tạo ra **1 vụ `burst`** (20 sự kiện) và **1 vụ `large_amount`** (1 sự kiện).
  - Nếu tính Recall theo từng sự kiện: bắt được `burst` nhưng bỏ sót `large_amount` sẽ cho Recall $20/21 = 95.2\%$ — **gây ảo giác cao**, trong khi thực tế đã bỏ lọt tới **50% số vụ gian lận!**
  - Do đó:
    - **Precision (alert-level):** $\text{Precision} = \frac{\text{TP}}{\text{TP} + \text{FP}}$ — đo tỷ lệ cảnh báo bắn ra mà chuyên viên vận hành không bị làm phiền oan.
    - **Recall (incident-level):** $\text{Recall} = \frac{|\text{incidents} \cap \text{detected}|}{|\text{incidents}|}$ — mỗi vụ việc gian lận (`incident_key`) có trọng số đúng bằng 1. Dùng phép giao 2 tập hợp (`_incidents & _detected`) nên kể cả khi query `window` báo cảnh báo **nhanh hơn** query `traffic` vài giây, Recall vẫn tuyệt đối chính xác và không bao giờ vượt quá 100%!
    - **F1:** $F_1 = \frac{2 \cdot P \cdot R}{P + R}$.

#### D. Điều phối Speed Layer (`streaming/job.py`, dòng 1–190) & Cơ chế Bên dưới của Spark Streaming

1. **`ThresholdCache` (dòng 45–65):**
   - Nạp bảng ngưỡng từ ES `thresholds` mỗi `300 giây` (5 phút) dựa trên `time.monotonic()`.
   - Nếu Elasticsearch tạm bận hoặc đang restart → bắt `ElasticError`, ghi log warning và **giữ nguyên bộ ngưỡng cũ**, Speed Layer không bao giờ sập vì ES chập chờn!
2. **`AlertSink` (dòng 67–89):**
   - Chạy bên trong `foreachBatch`: `rows = alerts.collect()` gom cảnh báo của micro-batch về Driver (chỉ vài chục dòng cảnh báo/batch nên cực nhẹ!).
   - Tính `latency_ms = now - doc["last_event_ms"]` (độ trễ đầu-cuối từ lúc sự kiện gian lận xảy ra tới lúc hệ thống phát hiện!).
   - Deduplicate ngay trong cùng micro-batch bằng `docs[doc["alert_id"]] = doc` rồi gọi `es.bulk("alerts", ..., upsert_only=("detected_at", "latency_ms"))`.
3. **`traffic_batch` (dòng 123–177):**
   - Gọi `batch = batch.cache()` trong `try ... finally: batch.unpersist()` vì micro-batch này thực hiện **2 Spark actions** (`groupBy("source").agg(...)` và `select("incident_key").distinct()`). Nếu không `.cache()`, Spark sẽ đọc lại Kafka 2 lần cho cùng 1 micro-batch; nếu quên `.unpersist()`, bộ nhớ executor sẽ bị rò rỉ!
   - Ghi đồng thời vào **`realtime_view`** (`doc_id = f"{batch_id}:{source}"`, idempotent) và **`metrics`** (snapshot `LiveScore`).
4. **Vì sao phải tách thành 4 Streaming Queries (`dòng 179–184`)?**
   - `window` cần **`outputMode("update")`** để phát cảnh báo ngay lập tức (nếu dùng `append`, Spark phải đợi đóng cửa sổ 5p + watermark 2p = **7 phút** mới bắn cảnh báo!).
   - `relay` là **stream-stream inner join**, Spark **bắt buộc `outputMode("append")`** (không hỗ trợ `update` mode cho stream-stream join).
   - `amount` cần nạp bảng ngưỡng động `thresholds.current()` mới nhất bên trong `foreachBatch` mà không cần khởi động lại query.
   - `traffic` chạy tổng hợp nhẹ theo `source` và tính TPS độc lập.
   - Mỗi query có thư mục checkpoint riêng: `/pigdata/checkpoints/speed/{amount,window,relay,traffic}`.
5. **Tại sao đặt `--shuffle-partitions 4` (Dev) / `6` (HA/K8s) thay vì mặc định `200` của Spark?**
   - Mặc định `spark.sql.shuffle.partitions = 200` thiết kế cho cụm hàng trăm core xử lý hàng terabyte!
   - Khi chạy streaming trigger 10 giây trên 2–4 cores, `200` shuffle partitions tạo ra **200 task siêu nhỏ** và **200 state store shard trên HDFS** cho MỖI micro-batch → chi phí lập lịch task tốn hàng chục giây, kéo độ trễ lên gấp 5–10 lần! Giảm xuống `4` hoặc `6` (bằng ~1–2× tổng số core) giúp micro-batch chạy gọn dưới 1 giây.
6. **Cơ chế Watermark 2 phút & State Store (tránh OOM khi chạy 24/7):**
   ```text
   Sự kiện mới nhất đã thấy:  max_event_time = 10:05:00
   Ngưỡng Watermark (2 phút):  W = 10:05:00 - 00:02:00 = 10:03:00
   ─────────────────────────────────────────────────────────────
   • Cửa sổ [09:57, 10:02) có window_end = 10:02 < W → XÓA KHỎI STATE STORE (giải phóng RAM!)
   • Cửa sổ [10:00, 10:05) có window_end = 10:05 >= W → GIỮ TRONG STATE STORE
   • Sự kiện đến muộn mang event_time = 10:01:30 < W → BỊ BỎ QUA (Late Data)
   • Sự kiện đến muộn mang event_time = 10:03:45 >= W → VẪN ĐƯỢC CẬP NHẬT BÌNH THƯỜNG
   ```
   - Với `relay` (range join `60s` + watermark `2m`), Spark tự tính mốc xóa state cho cả 2 vế `a` và `b`: mọi bản ghi cũ hơn `W - 60s` chắc chắn không thể khớp thêm cặp nào nữa nên tự động bị dọn sạch khỏi RAM.
7. **Cấu trúc thư mục Checkpoint của Spark (cơ sở của Zero Data Loss):**
   - `offsets/0, 1, 2...`: Write-Ahead Log ghi chính xác dải `(partition -> startOffset..endOffset)` Spark **sắp** xử lý trước khi chạy batch.
   - `commits/0, 1, 2...`: Ghi dấu batch đó đã xử lý và ghi sink thành công.
   - `state/`: Snapshot phiên bản của State Store (cửa sổ trượt, bộ đệm self-join).
   - **Khi crash giữa batch #42:** `offsets/42` đã có nhưng `commits/42` chưa có → khi khởi động lại, Spark đọc `offsets/42`, nạp lại `state/` từ batch #41, và **chạy lại chính xác batch #42**! Kết hợp với ES idempotent upsert theo `alert_id` → đạt **effectively-once (0 mất mát, 0 trùng lặp)**.

---

### 3.4. Tầng Storage & Batch Layer — HDFS Parquet, F1-Tuning & Replay (`batch/`)

#### A. Lưu trữ bất biến HDFS Parquet (`batch/hdfs_sink.py`, dòng 1–54)
- Đọc Kafka từ `earliest`, `keep_kafka_meta=True` (giữ lại `kafka_partition`, `kafka_offset`, `kafka_time` để truy vết kiểm toán), gắn cột phân vùng `date` và `hour` theo **UTC từ `event_time`**, ghi định dạng **Parquet** (nén Snappy mặc định) vào `hdfs://namenode:8020/pigdata/events`.
- Trigger **`30 seconds`**, `maxOffsetsPerTrigger=200,000`: **Tại sao trigger là 30s chứ không phải 1s?** Để tránh **bài toán Small Files của HDFS**! Mỗi file trên HDFS tốn ~150 byte metadata trên RAM NameNode; trigger 30s gom ~3,000–6,000 sự kiện vào mỗi file Parquet thay vì tạo hàng nghìn file li ti vài KB.
- **3 kỹ thuật tối ưu đọc của HDFS + Parquet:**
  1. **Partition Pruning (Cắt tỉa thư mục):** Nhờ `partitionBy("date", "hour")`, khi `load_events()` lọc `date >= utc_date(since) & date <= utc_date(until)`, Spark bỏ qua hoàn toàn các thư mục ngày ngoài phạm vi, không cần mở file!
  2. **Column Pruning (Cắt tỉa cột):** Parquet lưu dữ liệu theo **cột (columnar)**. Khi `fit_thresholds()` chỉ cần 4 cột (`asset`, `amount`, `is_injected`, `fraud_pattern`), Spark bỏ qua không đọc 11 cột còn lại trên đĩa.
  3. **Predicate Pushdown (Đẩy bộ lọc xuống Row Group):** Header/Footer của từng Row Group trong Parquet lưu sẵn `min/max` của từng cột (`timestamp`, `amount`). Nếu cả Row Group có `max(timestamp) < since_ms`, Spark bỏ qua luôn khối đó mà không cần giải nén!
- **HDFS `deploy/hadoop.env`:**
  - `dfs.replication=1` ở môi trường Dev (vì chỉ có 1 DataNode), nâng lên `2` trên Kubernetes (`deploy/k8s/base/configmap.yaml`, có 2 DataNodes).
  - `dfs.permissions.enabled=false`: Cho phép user `spark` bên trong container Spark ghi thẳng vào HDFS mà không bị lỗi phân quyền POSIX giữa container Hadoop (`root`) và Spark (`spark`).

#### B. Phân tích Lịch sử & Tối ưu Ngưỡng bằng F1 (`batch/jobs.py` & `batch/run.py`)
Mỗi giờ (`--hours 24 --every 3600` ở Docker, hoặc `CronJob "0 * * * *"` với `--every 0` ở K8s), `run_once()` làm 5 việc theo đúng thứ tự:

1. **`load_events(spark, path, since, run_at).cache()`:** Tải dữ liệu 24 giờ gần nhất từ HDFS Parquet, tự xử lý nhẹ nhàng nếu kho chưa có dữ liệu (`PATH_NOT_FOUND` → log warning, không crash).
2. **`fit_thresholds(events)` — Giải thích cặn kẽ thuật toán F1-Tuning (dòng 55–101):**
   - **Bước 1:** Chỉ lấy giao dịch hợp lệ `events.where(~F.col("is_injected"))` → nhóm theo `asset`, tính 5 phân vị ứng viên `(0.99, 0.995, 0.999, 0.9995, 0.9999)` bằng `F.percentile_approx("amount", list(quantiles), 10_000)` (độ chính xác `1/10,000 = 0.01%`). Loại bỏ các asset có `< 200` mẫu (`min_samples=200`) để tránh nhiễu thống kê.
     - *Tại sao phải loại `is_injected` khi tính phân vị?* Vì nếu trộn các lệnh gian lận $250,000 vào, chính gian lận sẽ kéo phân vị `p99.9` lên cao bất thường, làm hệ thống tự "mù" trước gian lận!
   - **Bước 2:** Dùng `F.posexplode("qs").alias("i", "threshold")` bung 1 hàng/asset thành 5 hàng ứng viên `(i=0..4, threshold)`.
   - **Bước 3:** Broadcast-join 5 ứng viên này với **toàn bộ `events`** (gồm cả giao dịch sạch lẫn gian lận `large_amount`), tính:
     - `tp`: `amount > threshold` VÀ `fraud_pattern == "large_amount"`
     - `fp`: `amount > threshold` VÀ `~is_injected`
     - `fn`: `amount <= threshold` VÀ `fraud_pattern == "large_amount"`
   - **Bước 4 — Ví dụ minh họa thực tế trên `BTCUSDT` (105,867 mẫu):**
     | Ứng viên (`i`) | Phân vị | Ngưỡng ($) | TP | FP | FN | Công thức $F_1 = \frac{2TP}{2TP+FP+FN}$ | Chọn? |
     |---|---|---:|---:|---:|---:|---:|---|
     | `i = 0` | `0.9900` | `$4,200` | 20 | 1,058 | 0 | `3.6%` | Loại (quá nhiều FP) |
     | `i = 1` | `0.9950` | `$8,900` | 20 | 529 | 0 | `7.0%` | Loại (quá nhiều FP) |
     | `i = 2` | `0.9990` | `$24,500` | 20 | 105 | 0 | `27.6%` | Loại |
     | `i = 3` | `0.9995` | `$41,200` | 20 | 52 | 0 | `43.5%` | Loại |
     | `i = 4` | `0.9999` | `$72,800` | 20 | 10 | 0 | **`80.0%`** | **ĐƯỢC CHỌN!** |
   - **Quy tắc phá hòa (dòng 87–88):** So sánh tuple `(f1_score, r.i)`. Nếu hai ứng viên cho cùng F1 (hoặc asset chưa có vụ `large_amount` nào nên `F1 = 0`), hệ thống chọn `r.i` lớn nhất (`0.9999`) → **ưu tiên ngưỡng chặt nhất để giảm thiểu cảnh báo giả**.
3. **`all_alerts(events, threshold_frame(spark, published), RuleConfig()).cache()`:** Chạy lại chính xác 4 luật trong `streaming/rules.py` bằng bộ ngưỡng vừa tối ưu, hợp nhất bằng `unionByName` rồi `.dropDuplicates(["alert_id"])`.
4. **`hourly_volume()` + `evaluate()`:** Tính khối lượng theo giờ (`hourly_volume`), độ chính xác từng luật + tổng (`rule_eval`), tỷ lệ phát hiện từng mẫu gian lận (`pattern_rate`) → đẩy hết lên ES `batch_view` với `doc_id` định danh rõ ràng (chạy lại cùng giờ sẽ ghi đè sạch, không bị nhân đôi).
5. **Đóng vòng phản hồi (`Closed-Loop Threshold Feedback`):**
   - Đẩy bảng ngưỡng mới lên ES `thresholds` (`id_field="asset"` → Speed Layer sẽ tự reload trong vòng tối đa 5 phút!).
   - Ghi nối đuôi (`mode("append")`) bảng ngưỡng kèm `run_at` xuống HDFS `/pigdata/thresholds` để lưu lịch sử biến động ngưỡng theo thời gian.

#### C. Phát lại dữ liệu HDFS (`batch/replay.py`, dòng 1–81)
- Dùng để: (1) Demo offline khi mất mạng Internet, (2) Kiểm thử tải nặng gấp `N×`, (3) Chạy lại dữ liệu lịch sử sau khi nâng cấp luật Speed Layer.
- **`--multiplier N` (dòng 55–61):** `events.crossJoin(F.broadcast(spark.range(N)))`, gắn thêm hậu tố `-x0`, `-x1`... vào `event_id` để mỗi bản sao là một sự kiện độc nhất.
- **`--shift-to-now` (dòng 62–70):** Tìm `last = max(timestamp)`, cộng bù `run - last` vào toàn bộ cột `timestamp` để sự kiện cuối cùng rơi đúng vào thời điểm hiện tại, đồng thời nối `#replay-{run}` vào `event_id`. **Nếu không có `--shift-to-now`, dữ liệu từ hôm qua đưa vào Speed Layer sẽ bị Watermark 2 phút loại sạch!**
- **`sortWithinPartitions("timestamp")` (dòng 75):** Sắp xếp lại theo thời gian trước khi bắn lên Kafka bằng đúng biểu thức `partition_key` (`binance → event_id`, còn lại `→ sender`).

---

### 3.5. Tầng Serving — Elasticsearch 5 Index, Dashboard UI & Grafana (`serving/`, `deploy/grafana/`)

#### A. Vì sao Elasticsearch & Explicit Mapping lại bắt buộc? (`serving/es.py`, dòng 1–188)
- **Inverted Index vs Doc Values:**
  - Mặc định khi đẩy một chuỗi như `"bc1q9sxd-h3a5k"` vào ES không có mapping, ES tạo kiểu `text` (tách từ theo dấu gạch nối để tìm kiếm toàn văn) — **không thể chạy `terms` aggregation hay `sort` trực tiếp**, hoặc gây bùng nổ bộ nhớ Fielddata.
  - Khai báo tường minh `KEYWORD = {"type": "keyword"}` bảo ES lưu nguyên chuỗi trong cấu trúc cột **Doc Values** trên đĩa → aggregation `top_entities`, `by_rule`, `by_source` chạy trong vài mili-giây!
  - Khai báo `DATE = {"type": "date", "format": "epoch_millis||strict_date_optional_time"}` cho phép nhận trực tiếp số nguyên epoch millisecond từ Python/Spark mà vẫn hiểu truy vấn `range` thời gian của Grafana.
- **Chi tiết 5 Index Serving:**
  1. `alerts` (`_id = alert_id`): Chi tiết từng cảnh báo, `detected_at`, `latency_ms`, `is_true_positive`, `incident_keys`.
  2. `metrics` (`_id` tự sinh): Snapshot lũy kế `LiveScore` (`tp`, `fp`, `fn`, `precision`, `recall`, `f1`, `events_per_sec`) mỗi micro-batch.
  3. `realtime_view` (`_id = "{batch_id}:{source}"`): Lưu lượng và số ví riêng biệt theo từng `source` mỗi micro-batch.
  4. `batch_view` (`_id = "{kind}:{hour}:{key}"`): Kết quả tầng Batch gồm 3 loại (`kind`): `hourly_volume`, `rule_eval`, `pattern_rate`.
  5. `thresholds` (`_id = asset`): Ngưỡng F1-tuned mới nhất của từng tài sản (`BTCUSDT`, `ETHUSDT`, `BTC`...).
- **Cơ chế Client thuần `urllib` + Retry (`dòng 111–168`):**
  - Không cần cài thêm thư viện `elasticsearch-py` lên Spark image (giảm kích thước Docker image, tránh lệch version client/server 8.x).
  - Chỉ retry khi lỗi mạng (`URLError`, `TimeoutError`, `ConnectionError`) hoặc lỗi máy chủ HTTP `>= 500` (exponential backoff `1→2→4→8→16s`, tối đa 5 lần). Lỗi client `4xx` (như `404` index chưa tạo, `400` sai cú pháp) trả về ngay để xử lý logic, không lặp vô ích.
  - **Bulk API NDJSON (`dòng 146–168`):** Mỗi document gồm 2 dòng JSON ngăn cách bằng `\n` (`Content-Type: application/x-ndjson`), kiểm tra trường `resp.get("errors")` để không bỏ sót lỗi từng phần tử (lưu ý: ES Bulk trả HTTP `200 OK` ngay cả khi có item bên trong bị lỗi!).

#### B. Dashboard UI tối giản & Kiểm định Impeccable Critique (`serving/dashboard.py`, `serving/static/*`)
- **Backend (`serving/dashboard.py`):**
  - Dùng `ThreadingHTTPServer` (xử lý nhiều request đồng thời bằng stdlib Python, tốn ~30 MB RAM).
  - `/api/overview?window={15m|1h|24h}&rule={all|amount|burst|smurfing|relay}`: Thực hiện 5 truy vấn ES (1 `metrics` range, 1 `alerts` kèm 3 aggregations `by_rule`, `top_entities`, `p50_latency`, 1 `batch_view`, 1 `realtime_view`, 1 `thresholds`).
  - **Fallback minh bạch:** Nếu Elasticsearch đang tắt và bật `--allow-snapshot` (mặc định), server nạp [serving/snapshot.json](file:///Users/iamqazolp/Documents/Projects/pigdata/serving/snapshot.json) (dữ liệu thật từ lần chạy Phase 4) và gán nhãn rõ `"mode": "snapshot"` trên thanh tiêu đề để không đánh lừa người xem.
  - `/api/health`: Trả trạng thái kết nối ES và số lượng document của cả 5 index.
- **Frontend (`serving/static/{index.html,styles.css,app.js}`):**
  - Thuần HTML/CSS/Vanilla JS + vẽ biểu đồ bằng **SVG trực tiếp** (0 dependency npm/React/Chart.js, mở tức thì <50ms).
  - Bảng màu kỹ thuật sáng mát (`#f5f7f9` nền, `#ffffff` card, `#0f766e` deep teal làm 1 màu nhấn duy nhất), font `IBM Plex Sans` + `IBM Plex Mono` (`tabular-nums` giúp số thẳng hàng tuyệt đối).
  - **Kiểm định `impeccable detect` (62 luật thiết kế UI) + Playwright (2 vòng):** Sửa sạch `flat-type-hierarchy` (`h1` 22px / `h2` 16px = `1.375:1`), `em-dash-overuse`, cắt nhãn trục X, thang trục Y accuracy (`80–100%`), cân bằng chiều cao 2 panel, và tràn ngang mobile (`390×844`) → kết quả cuối cùng **0 anti-patterns, 0 advisories, 0px horizontal overflow** (chi tiết & 4 ảnh chụp tại `docs/IMPECCABLE_CRITIQUE.md`).
- **Grafana Auto-Provisioning (`deploy/grafana/`):**
  - Tự động gắn datasource Elasticsearch (`http://elasticsearch:9200`) và dashboard `pigdata.json` qua volume read-only; bật `GF_AUTH_ANONYMOUS_ENABLED=true` (Viewer) nên mở `http://localhost:3001` là thấy ngay biểu đồ không cần đăng nhập.

---

### 3.6. Hạ tầng Triển khai — Docker Compose Dev/HA & Kubernetes (`deploy/k8s/`)

#### A. Từ Docker Dev (1 node) → Docker HA → Kubernetes Multi-Node

| Khía cạnh | `docker-compose.yml` (Dev) | `docker-compose.ha.yml` (HA) | `deploy/k8s/base/` (K3s 3-node) |
|---|---|---|---|
| Kafka Brokers | 1 broker (`RF=1`, `3p`) | **3 brokers** (`RF=2`, `min.ISR=2`, `6p`) | **StatefulSet 3 replicas** (`RF=2`, `min.ISR=2`, `6p`, PVC `5Gi`/broker) |
| HDFS | 1 NameNode + 1 DataNode (`rep=1`) | 1 NameNode + 1 DataNode | **StatefulSet 1 NN + 2 DNs** (`rep=2`, PVC `5Gi`/`10Gi`) |
| Spark Workers | 1 worker (`4c / 3g`) | **2 workers** (`4c/3g` + `2c/2g`) | **Deployment 2 replicas** (`2c/2g` mỗi pod) + **`PodDisruptionBudget (minAvailable: 1)`** |
| Batch Layer | Container vòng lặp `--every 3600` | Container vòng lặp `--every 3600` | **`CronJob` (`0 * * * *`)** với `--every 0`, `concurrencyPolicy: Forbid` |
| Phân tán node | 1 máy host | 1 máy host | **`podAntiAffinity`** ưu tiên đặt các pod Kafka & Spark Worker lên node vật lý khác nhau |

#### B. Giải thích 7 khái niệm Kubernetes trong `deploy/k8s/` (dễ bị hỏi khi bảo vệ!)
1. **Tại sao Kafka và HDFS dùng `StatefulSet` + `Headless Service (clusterIP: None)` thay vì `Deployment`?**
   - `Deployment` tạo pod có tên ngẫu nhiên (`spark-worker-7f8b9...`) và dùng chung cấu hình, phù hợp dịch vụ không trạng thái (stateless).
   - `StatefulSet` cấp cho mỗi pod một **tên định danh cố định có thứ tự** (`kafka-0`, `kafka-1`, `kafka-2`) kết hợp `Headless Service` tạo DNS riêng từng pod (`kafka-0.kafka-headless.pigdata.svc.cluster.local`), giúp `KAFKA_CONTROLLER_QUORUM_VOTERS` biết chính xác địa chỉ từng broker và `volumeClaimTemplates` gắn chết ổ PVC `kafka-data-kafka-0` vào đúng `kafka-0` khi pod bị tạo lại!
   - Xem cách tính `KAFKA_NODE_ID` tự động trong `deploy/k8s/base/kafka.yaml` (dòng 69): `export KAFKA_NODE_ID=$((${HOSTNAME##*-} + 1))` → `kafka-0` thành ID `1`, `kafka-1` thành ID `2`, `kafka-2` thành ID `3`!
2. **Tại sao `batch-layer` trên K8s chuyển từ vòng lặp `while True` sang `CronJob` (`deploy/k8s/base/jobs.yaml`, dòng 79–123)?**
   - Job Batch chỉ chạy ~1–2 phút mỗi giờ. Chạy bằng `CronJob` với `--every 0` giúp pod chạy xong tự thoát (`Completed`), giải phóng toàn bộ 768 MiB–1.2 GiB RAM cho cụm trong 58 phút còn lại!
   - `concurrencyPolicy: Forbid`: Nếu lượt chạy trước quá nặng chưa xong khi tới giờ mới, K8s **không khởi chạy lượt chồng chéo** gây tranh chấp tài nguyên.
3. **`PodDisruptionBudget` (`spark-worker-pdb`, `minAvailable: 1`):** Bảo vệ cụm khi quản trị viên nâng cấp/drain node K8s — K8s không bao giờ tắt đồng thời cả 2 Spark Worker làm gián đoạn Speed Layer.
4. **`ConfigMap` (`pigdata-config`, `hadoop-config`):** Tách toàn bộ cấu hình (`KAFKA_BOOTSTRAP`, `HDFS_URL`, `ES_URL`, `dfs.replication=2`) khỏi Docker image; đổi cấu hình không cần build lại image.
5. **`readinessProbe`:** K8s chỉ định tuyến lưu lượng vào pod khi cổng dịch vụ thực sự sẵn sàng (Kafka mở cổng `29092`, NameNode trả HTTP 200 tại `/webhdfs/v1/?op=GETFILESTATUS`, Spark Master mở `:8080`).
6. **Sự khác nhau giữa `deploy/k8s/base/` (Kustomize) và `deploy/k8s/operators/` (CRDs):**
   - `base/` chạy ngay trên cụm K3s/Minikube mới cài không cần cài thêm Operator bên thứ 3 — gọn nhẹ, dễ kiểm chứng trong phòng lab.
   - `operators/` cung cấp manifest **Custom Resource Definitions (CRD)** chuẩn doanh nghiệp cho **Strimzi** (`Kafka`, `KafkaNodePool`, `KafkaTopic`), **Spark Operator** (`SparkApplication`, `ScheduledSparkApplication`), và **ECK** (`Elasticsearch`, `Kibana`) — tự động hóa rolling upgrade, chứng chỉ TLS và tái cân bằng partition ở quy mô production.
7. **`deploy/k8s/setup-k3s.sh`:** Tự động hóa cài đặt cụm K3s 3 node (1 server + 2 agents), build & import image `pigdata-ingest`, `pigdata-spark`, `pigdata-dashboard` vào containerd của K3s rồi chạy `kubectl apply -k deploy/k8s/base`.

---

### 3.7. Thực nghiệm Mở rộng, Chịu lỗi & 66 Automated Tests (`scripts/`, `tests/`)

#### A. Giải thích bộ Benchmark Phase 7 (`scripts/benchmark_phase7.py`)
1. **Thí nghiệm 1 — Parallelism Scaling (cố định 40,000 sự kiện, thay đổi số core & partition):**
   - Chạy lần lượt 4 cấu hình trên PySpark 4.3.0: `local[1]` + `3p`, `local[2]` + `3p`, `local[4]` + `6p`, `local[6]` + `6p`.
   - **Kiểm chứng tính đúng đắn (Invariance):** Cả 4 cấu hình đều sinh ra chính xác **`172` cảnh báo** → chứng minh tăng mức song song không làm thay đổi kết quả nghiệp vụ!
   - **Kết quả:** Thời gian giảm từ **`4.013s → 1.483s`**, thông lượng tăng **`9,967 → 26,980 ev/s` (`2.71×` speedup)**.
2. **Thí nghiệm 2 — Replay Load Scaling (cố định `4 cores / 6 partitions`, nhân tải `1× → 8×`):**
   - `1× (10k)` = `4,978 ev/s` (`49` alerts) → `2× (20k)` = `11,702 ev/s` (`98` alerts) → `4× (40k)` = `16,285 ev/s` (`196` alerts) → `8× (80k)` = `32,135 ev/s` (`392` alerts).
   - **Chú ý điều thú vị:** Cảnh báo tăng tuyến tính hoàn hảo (`49 × 1, × 2, × 4, × 8`), còn thông lượng tăng vọt từ `4,978` lên `32,135 ev/s` vì chi phí cố định khởi tạo job Spark (~1.5s) được dàn trải đều trên 80,000 sự kiện!
3. **Thí nghiệm 3 — Fault-Tolerance Checkpoint Crash-Recovery:**
   - Giai đoạn 1: Đưa `4,000` sự kiện đầu vào nguồn file streaming → chạy `availableNow=True` → ghi kết quả + lưu checkpoint → **dừng cứng `spark1.stop()`** mô phỏng crash.
   - Giai đoạn 2: Khi Spark đang tắt, `8,000` sự kiện mới tiếp tục đổ vào nguồn.
   - Giai đoạn 3: Khởi tạo `SparkSession` mới (`spark2`) trỏ vào **cùng thư mục checkpoint** → đo thời gian phục hồi **`2.47s`**.
   - **Đối chiếu kết quả:** Tổng vào = `12,000`, tổng ra = `12,000` (`unique = 12,000`), **`lost = 0`**, **`duplicates = 0`**, tổng cảnh báo khớp tuyệt đối **`21 / 21`** so với lần chạy liền mạch!

#### B. Chaos Testing trực tiếp cấp cụm (`scripts/chaos_test.py`)
- Tự động đọc tổng số sự kiện hiện tại từ ES `metrics`, sau đó **kill đột ngột** container `spark-worker-2` hoặc `kafka-3` (trên Docker HA) hoặc `kubectl delete pod --grace-period=0 --force` (trên K8s), rồi theo dõi ES `metrics` xác nhận số sự kiện tiếp tục tăng trở lại và in ra thời gian phục hồi (giây).

#### C. Bộ 62 Unit & Integration Tests (`tests/`)
| File test | Số test chính & Phạm vi kiểm chứng |
|---|---|
| `tests/test_parsers.py` | Kiểm chứng `Event` validation (kể cả bẫy `bool`), fixture thật của Binance, Blockchain fan-out/OP_RETURN, PaySim, `partition_key`, và độ hội tụ tỷ trọng 4 kịch bản Injector |
| `tests/test_schema.py` | Kiểm chứng Spark `decode`, lọc JSON lỗi, `timestamp_millis` UTC, `partition_columns`, `asset` & `incident_key` |
| `tests/test_rules.py` | Kiểm chứng cả 4 luật Spark (`amount`, `burst` + lọc sàn `n_times>=5`, `smurfing` + lọc dust `avg=0`, `relay` + lọc `sender==receiver` & ping-pong) và chống trùng cửa sổ chồng lấn |
| `tests/test_metrics.py` | Kiểm chứng `LiveScore` alert-level Precision, incident-level Recall, xử lý alert đến trước traffic, thread-safety |
| `tests/test_batch.py` | Kiểm chứng `load_events` partition pruning, `hourly_volume`, `fit_thresholds` F1-tuning + phá hòa, `evaluate` |
| `tests/test_es.py` | Mock HTTP server kiểm chứng `ensure_indices`, Bulk NDJSON, `upsert_only`, retry backoff trên 5xx và không retry 4xx |
| `tests/test_serving.py` | Kiểm chứng `/api/overview`, `/api/health`, filter theo luật/cửa sổ thời gian, và chế độ `snapshot` fallback |
| `tests/test_k8s_manifests.py` | Parse chặt toàn bộ YAML K8s base + operators (Ruby Psych), xác nhận StatefulSet/CronJob/PDB, JSON Grafana và cú pháp `bash -n setup-k3s.sh` |
| `tests/test_benchmarks.py` | Kiểm chứng tính toàn vẹn số liệu `phase7_results.json`, bộ render SVG biểu đồ mở rộng/chịu lỗi/MLlib và chaos recovery |
| `tests/test_ml.py` | Kiểm chứng 11 đặc trưng không leakage, trích xuất hành vi (self-transfer, smurf CV, relay ratio/gap), huấn luyện/lưu/nạp `PipelineModel` và chấm điểm `ml_alerts` |

---

### 3.8. Tầng Machine Learning — Spark MLlib (`batch/ml.py` & Query #5 `ml`)

Để khắc phục hạn chế "ngưỡng cứng dễ bị lách" của 4 luật Rule-Based, hệ thống tích hợp trọn vẹn vòng đời **Machine Learning trên Spark MLlib 4.3.0** xuyên suốt cả Batch Layer và Speed Layer:

1. **11 đặc trưng hành vi thuần túy — Tuyệt đối không Data Leakage (`FEATURE_COLUMNS`, `batch/ml.py:39-51`):**
   - **Quy tắc sống còn:** Tuyệt đối **CẤM** đưa `source`, `event_id`, `is_injected`, `fraud_pattern`, hay `incident_key` vào mô hình! (Nếu đưa `source`, mô hình sẽ "ăn gian" học ngay luật `if source == "injector" then fraud` đạt 100% giả tạo).
   - 11 đặc trưng đều tính từ hành vi quan sát được:
     - Nhóm giá trị: `log_amount`, `amount_to_threshold_ratio` (so với ngưỡng F1 từng tài sản, bất biến đơn vị BTC/USDT), `is_trade`.
     - Nhóm cấu trúc ví & UTXO: `is_self_transfer` (`sender == receiver`, tự lọc 37% tiền thừa Bitcoin).
     - Nhóm tần suất & chia nhỏ (chỉ tính trên `transfer`, bằng 0 với lệnh sàn): `sender_tx_count`, `sender_distinct_receivers`, `sender_distinct_times`, `sender_amount_cv` (chỉ tính khi `count >= 2` để ví 1 giao dịch không bị nhầm thành `CV = 0` giống `smurfing`!), `sender_amount_ratio`.
     - Nhóm dây chuyền rửa tiền: `relay_in_ratio`, `relay_gap_s` (ghép giao dịch ra với giao dịch vào gần nhất trong 60 giây).
2. **Huấn luyện nghiêm ngặt trên Batch Layer (`train_and_evaluate`, `batch/ml.py:242-345`):**
   - **Cân bằng lớp (`_add_class_weights`):** Gắn trọng số lớp nghịch đảo `class_weight = min(neg / pos, 25.0)` để mô hình không bị lười dự đoán toàn bộ là `0` khi gian lận chỉ chiếm ~2–3.5%.
   - **Chia 80/20 theo `incident_key` (Incident-Grouped Split):** Mọi sự kiện thuộc cùng 1 vụ gian lận rơi trọn vào tập Train hoặc tập Test, ngăn rò rỉ thông tin giữa 2 tập!
   - Huấn luyện song song **`RandomForestClassifier`** (40 cây, độ sâu 7) và **`GBTClassifier`** (30 vòng, độ sâu 5), chọn mô hình có `(event_f1, auc_pr)` cao nhất, lưu `PipelineModel` xuống HDFS `/pigdata/models/fraud_ml` và ghi bản đánh giá so sánh lên ES `batch_view` (`kind: "ml_eval"`).
3. **Thực nghiệm đối chiếu Rule-Based vs Spark MLlib (`scripts/benchmark_ml.py` — 25,002 sự kiện, 4,987 holdout / 47 vụ gồm cả biến thể cận biên):**
   - **Rule-Based (4 luật cứng):** Precision **98.1%** (`1 FP`), Incident Recall `89.4%` (`42/47` vụ — bỏ lọt 5 vụ lách ngay dưới ngưỡng cứng như `burst` 12 tx hay `relay` 93%), F1 `93.5%`.
   - **Spark MLlib `RandomForest`:** Precision `92.0%` (`12 FP`), Incident Recall **100.0%** (`47/47` vụ), F1 **95.8%**, AUC-ROC **99.95%**, AUC-PR **98.1%**.
   - **Spark MLlib `GBTClassifier`:** Precision `92.0%`, Incident Recall **100.0%**, F1 **95.8%**, AUC-PR `96.2%`.
   - **Hybrid (Rule OR ML):** Incident Recall **100.0%** (`47/47` vụ), kết hợp khả năng giải thích tức thì của Rule với độ phủ tổng quát của MLlib!
4. **Chấm điểm thời gian thực trong Speed Layer (`streaming/job.py:52-69, 146-151`):**
   - `ModelCache` nạp lại `PipelineModel` từ HDFS `/pigdata/models/fraud_ml` mỗi **15 phút (`900s`)** (nếu Batch chưa train lần đầu thì trả `None`, 4 luật kia vẫn chạy bình thường không hề bị ảnh hưởng).
   - **Query #5 (`ml`)** chạy `ml_alerts()` chấm xác suất `fraud_prob >= 0.65`, phát cảnh báo chuẩn `rule = "ml"` vào chung ES `alerts` và cho phép lọc bằng nút **`ML`** trên Dashboard!

---

## Phần 4 · Sổ tay Tác chiến Bảo vệ Trực tiếp (Live Defense Playbook)

### 4.1. Thầy/Cô hỏi chứng minh điểm nào → Mở đúng file & dòng đó!

| Yêu cầu của Giảng viên | Mở ngay file & dòng | Điểm nhấn cần chỉ vào màn hình |
|---|---|---|
| "Schema chung của em đâu?" | `ingestion/schema.py` (L10–39) & `streaming/schema.py` (L18–31) | 10 trường khớp 100%, bất biến `frozen=True`, không có trường số dư |
| "Chia partition Kafka thế nào để không skew?" | `ingestion/producer.py` (L20–21) | `event_id` cho `binance`, `sender` cho các nguồn ví |
| "Chứng minh không bị data leakage đi!" | `streaming/rules.py` (L84–219) | Cả 4 luật không hề có `is_injected` hay `fraud_pattern` trong `where`/`join` |
| "Làm sao biết `burst` không bắt nhầm sàn Bitcoin?" | `streaming/rules.py` (L129, L142) | `approx_count_distinct("timestamp") >= 5` (`burst_min_times`) |
| "Làm sao cửa sổ trượt không tạo 5 cảnh báo trùng?" | `streaming/rules.py` (L69–74, L168–169) | `sha1(rule \| entity \| first_event_ms)` không có `window_start` |
| "Sao cập nhật cảnh báo không làm sai `latency_ms`?" | `serving/es.py` (L146–158) & `streaming/job.py` (L85) | `update` + `upsert` với `upsert_only=("detected_at", "latency_ms")` |
| "Speed Layer lấy ngưỡng từ Batch kiểu gì?" | `streaming/job.py` (L45–65, L119–121) | `ThresholdCache` TTL 300s gọi `es.search_all("thresholds")` trong `amount_batch` |
| "Công thức F1-tuning ngưỡng viết ở đâu?" | `batch/jobs.py` (L55–101) | Lọc `~is_injected` → 5 quantiles → broadcast join → chọn `(f1, r.i)` lớn nhất |
| "Làm sao replay dữ liệu cũ qua Watermark 2 phút?" | `batch/replay.py` (L55–70) | `--shift-to-now` cộng `run - max_ts` và `--multiplier` nhân bản sự kiện |
| "Tách 4 streaming query ở đâu?" | `streaming/job.py` (L179–184) | `amount`, `window` (`update`), `relay` (`append`), `traffic` + checkpoint riêng |
| "Tỷ lệ 4 mẫu gian lận chia đều thế nào?" | `ingestion/sources/injector.py` (L40–48, L185–214) | `incident_weight = event_share / avg_events` + vòng lặp `credits` |
| "Elasticsearch mapping nằm đâu?" | `serving/es.py` (L14–104) | 5 index explicit mapping (`KEYWORD`, `DATE epoch_millis`) |
| "Cấu hình K8s chịu lỗi & CronJob đâu?" | `deploy/k8s/base/kafka.yaml`, `spark.yaml`, `jobs.yaml` | Kafka StatefulSet 3b, Spark Worker PDB `minAvailable: 1`, Batch `CronJob` |
| "Bằng chứng test tự động & benchmark đâu?" | `docs/benchmarks/phase7_results.json` & `tests/` | Chạy `.venv/bin/python -m pytest -q tests/` (62 passed) |

### 4.2. Các Lệnh Demo Chạy Ngay Trong Phòng Bảo vệ

**1. Demo tức thì KHÔNG cần mạng / KHÔNG cần Docker (chạy trong <5 giây):**
```bash
# 1) Chạy Dashboard UI ngay trên laptop (tự hiện snapshot thật từ Phase 4):
.venv/bin/python -m serving.dashboard --port 3000
# Mở http://localhost:3000 → chuyển đổi TPS / Accuracy, bấm lọc Amount / Burst / Smurfing / Relay

# 2) Chạy kiểm chứng toàn bộ 62 unit & integration tests (PySpark + ES + Serving + K8s):
.venv/bin/python -m pytest -q tests/

# 3) Chạy lại toàn bộ benchmark mở rộng & crash-recovery (mất ~45 giây):
.venv/bin/python scripts/benchmark_phase7.py
```

**2. Demo toàn cụm Docker Compose (nếu chạy sẵn cụm):**
```bash
docker compose up -d --build
.venv/bin/python scripts/check_layers.py        # Kiểm tra Kafka + HDFS + 5 index ES
# Mở:
# - PigData Dashboard: http://localhost:3000
# - Grafana:           http://localhost:3001
# - Kafka UI:          http://localhost:8081
# - Spark Master UI:   http://localhost:8080
# - HDFS NameNode UI:  http://localhost:9870
```

### 4.3. Bảng Con số Thực nghiệm Phải Thuộc Lòng (Phases 1–7)

| Hạng mục | Con số thực đo |
|---|---|
| Soak test ổn định (Phase 1–2) | **13+ giờ**, **`1,327,457` sự kiện**, **0 lỗi schema**, đỉnh **`700.5 ev/s`** |
| Phân bố 3 partition Kafka (sau fix key) | **`34.1% / 32.5% / 33.4%`** (trước fix chỉ băm `sender`: dồn >57% vào 2 mã BTC/ETH) |
| Kho HDFS Parquet thực tế (Phase 3) | **`233,239` sự kiện**, **`21` tài sản** (`BTCUSDT`: 105,867; `ETHUSDT`: 45,615; `BTC`: 6,678) |
| Hiệu quả F1-Tuning trên luồng live 15s (3,854 ev) | Ngưỡng cố định `p99.5`: F1 **`85.8%`** (`10 FP`) → F1-Tuned: F1 **`96.7%`**, Precision **`100%`** (`0 FP`), Recall **`93.5%`** |
| Speed Layer live trên Docker (40,187 ev @ 104.1 ev/s) | `burst` **100% P (`p50 7.1s`)**, `smurfing` **100% P (`p50 9.3s`)**, `relay` **94.1% P (`p50 12.8s`)**, `amount` **90.0% P (`p50 14.2s`)**; `LiveScore` tổng **F1 `90.7%`** (`P 88.8%`, `R 92.8%`) |
| Kiểm định UI (`impeccable detect`) | **0 anti-patterns · 0 advisories · 0px mobile overflow** (`1440×900` & `390×844`) |
| Benchmark Parallelism (40,000 ev, 172 alerts) | `1c/3p`: **`9,967 ev/s`** (`1.00×`) → `6c/6p`: **`26,980 ev/s`** (**`2.71×`** speedup, `1.483s`) |
| Benchmark Replay Load (`4c/6p`, `1× → 8×`) | `10k → 80k` ev: **`4,978 → 32,135 ev/s`**, alerts tuyến tính **`49 → 98 → 196 → 392`** |
| Benchmark Crash-Recovery (Checkpoint) | `12,000` in = `12,000` out (`4k` trước crash + `8k` lúc tắt): **`0 lost · 0 dup · 21/21 alerts · 2.47s`** |
| Test Suite tự động | **`62 / 62 passed`** trên PySpark 4.3.0 |

### 4.4. Giải mã Toàn bộ Mốc Thời gian trên Slide (Tránh nhầm `5m` thành `5ms`)

> **Bài học xương máu khi thuyết trình:** Trên `progress_slides.html` (Slide 2: `reload thresholds (5m)`, Slide 9: `update · 5m / 1m`), ký hiệu **`5m` là 5 phút (`5 minutes = 300 giây`), KHÔNG phải `5ms` (5 mili-giây)**! Toàn hệ thống không có bất kỳ thông số nào là `5ms`. Dưới đây là toàn bộ 10 mốc thời gian thật trong mã nguồn để trả lời không bao giờ lộn đơn vị:

| Mốc thời gian | Đơn vị thật | Nằm ở đâu trong code | Ý nghĩa & Lý do chọn đúng con số này |
|---|---|---|---|
| `0 ms` (`t = +0ms`) | Mili-giây | `ingestion/sources/injector.py:143` | Toàn bộ 8–12 giao dịch `smurfing` phát tại **cùng 1 mili-giây** (`now_ms`) để giả lập chia nhỏ tức thời |
| `20 ms` | Mili-giây | `ingestion/producer.py:52` | `linger_ms=20`: Kafka producer gom tin 20ms thành 1 batch TCP giảm tải mạng mà chỉ thêm 0.02s trễ |
| `50–300 ms` | Mili-giây | `ingestion/sources/injector.py:117` | Khoảng giãn cách `Δt` giữa 2 giao dịch liên tiếp trong 1 vụ **`burst`** (15–25 giao dịch trong 1–6 giây) |
| `200–800 ms` | Mili-giây | `ingestion/sources/injector.py:166` | Thời gian chuyển tiếp mỗi chặng trong chuỗi rửa tiền **`rapid_relay`** (4–6 chặng) |
| `10 s` | Giây | `streaming/job.py:38` | Chu kỳ micro-batch (`--trigger "10 seconds"`) của Speed Layer → tạo ra độ trễ trung vị `p50 = 7.1–14.2s` |
| `30 s` | Giây | `batch/hdfs_sink.py:26` | Chu kỳ ghi HDFS Parquet (`--trigger "30 seconds"`) để gom hàng nghìn bản ghi/file, tránh bài toán Small Files |
| `60 s` | Giây | `streaming/rules.py:59, 192` | `relay_max_gap_s=60`: cửa sổ tối đa để ghép 2 giao dịch nối tiếp `A → B → C` trong stream-stream self-join |
| `1 min` (`1m`) | Phút | `streaming/rules.py:54` | Bước trượt (`slide = "1 minute"`) của cửa sổ `burst`/`smurfing` |
| `2 min` (`2m`) | Phút | `streaming/job.py:39` | Watermark (`--watermark "2 minutes"`): chấp nhận sự kiện trễ tới 2 phút rồi dọn RAM State Store |
| **`5 min` (`5m = 300s`)** | **Phút** | `streaming/job.py:40` & `rules.py:53` | Dùng ở **2 nơi**: (1) `ThresholdCache` nạp lại ngưỡng từ ES mỗi **300 giây** (`12` request/giờ thay vì spam ES mỗi 10s, trong khi Batch chạy 1h/lần); (2) độ rộng cửa sổ trượt **`5 minutes`** của `burst` và `smurfing` |
| `15 min` (`900s`) | Phút | `streaming/job.py:42` | `ModelCache` nạp lại mô hình Spark MLlib từ HDFS `/pigdata/models/fraud_ml` mỗi 15 phút không cần restart luồng |
| `1 hour` (`3600s`) | Giờ | `batch/run.py:32` & `jobs.yaml:85` | Chu kỳ chạy Batch Layer (`--every 3600` / CronJob `0 * * * *`) trên lát cắt 24 giờ gần nhất |

### 4.5. So sánh Chọn Công nghệ, 4 Hạn chế Trung thực & 4 Bẫy Nhân quả (What-If)

**A. Tại sao chọn công nghệ này mà không chọn cái khác?**
- **Spark Streaming vs Flink:** Dùng chung đúng 1 bộ máy & 1 ngôn ngữ PySpark cho Speed, Batch và MLlib (dùng chung `schema.py` & `rules.py`). Bài toán giám sát chấp nhận Near Real-time (`7–14s`), không cần nuôi 2 hệ thống tách biệt.
- **Lambda vs Kappa:** HDFS Parquet lưu cột bất biến siêu gọn phục vụ F1-tuning 24h, huấn luyện MLlib và Replay — không bắt Kafka giữ dữ liệu lịch sử dài ngày.
- **RandomForest / GBT (MLlib) vs Deep Learning (LSTM):** Dữ liệu dạng bảng 11 đặc trưng mất cân bằng 2%: cây quyết định huấn luyện vài giây trên CPU, giải thích được Feature Importance, không cần GPU và nhúng thẳng vào Spark JVM.
- **Hybrid (Rule + MLlib) vs Chỉ Luật / Chỉ AI:** Luật giữ Precision `98.1%` & dễ giải trình; MLlib bịt ca lách ngưỡng đẩy Recall lên `100%`.

**B. 4 Hạn chế trung thực (chủ động nói trước để ghi điểm với hội đồng):**
1. **Nhãn gian lận được tiêm giả lập (`Fraud Injector ~2%`):** Vì Binance/Bitcoin công khai không có nhãn gian lận thật; hướng mở rộng là thêm vòng chuyên viên duyệt (Human-in-the-loop) tích lũy nhãn thật.
2. **Cold Start của MLlib ở lần chạy đầu tiên:** Khi HDFS chưa có dữ liệu để Batch chạy lần 1, Speed Layer tự động chạy an toàn bằng 4 luật cứng và tự bật Query #5 (`ml`) ngay khi có mô hình đầu tiên.
3. **Bản Dev laptop dùng 1 Broker (`RF=1`):** Tối ưu để chạy trọn 15 container trên 6 GB RAM; chịu lỗi đa node được tách sẵn ở `docker-compose.ha.yml` (3 broker KRaft) và `deploy/k8s/base` (K3s 3 nodes).
4. **Độ trễ mức giây (`7.1–14.2s`) do trigger `10s`:** Phù hợp giám sát cảnh báo Near Real-time; nếu cần chặn thanh toán thẻ dưới `100ms` (inline blocking) cần Flink và cụm lớn hơn.

**C. 4 Câu hỏi Nhân quả ("Nếu sửa X thì sao?"):**
- **Hạ trigger từ `10s → 1s`?** Trễ giảm còn `~1–2s`, nhưng 5 queries tạo gấp 10 lần file checkpoint nhỏ trên HDFS (bài toán Small Files cho NameNode) và tốn CPU cho micro-batch rỗng.
- **Xóa Watermark `2 phút`?** Spark không bao giờ dám xóa State Store cũ → RAM phình dần rồi chết OOM sau vài giờ.
- **Đưa `source` / `is_injected` vào 11 đặc trưng MLlib?** Rò rỉ đáp án (Data Leakage): điểm ảo 100% lúc thi nhưng vô dụng ngoài đời (`tests/test_ml.py` chặn cứng).
- **Tắt Broker 3 trên cụm 3 broker HA?** Với `RF=2, min.ISR=2` (CP): 0 mất tin, đọc bình thường, ghi tạm dừng ở P2 (ISR=1<2). Nâng lên `RF=3` giúp vừa 0 mất tin vừa ghi liên tục.

---

## Phần 5 · Ngân hàng 52 Câu hỏi "Chống Sấy"

*(Mỗi câu trình bày rõ **ý đồ câu hỏi** + **câu trả lời ngắn gọn, trúng trọng tâm**.)*

### Nhóm A · Bài toán, Dữ liệu & Kiến trúc Lambda (Câu 1–8)

**1. Tại sao dùng Kiến trúc Lambda mà không dùng Kappa (chỉ giữ Streaming)?**
> **Trả lời:** Speed Layer chỉ giữ trạng thái trong cửa sổ ngắn (5 phút) để phản hồi vài giây, nhưng bài toán cần phân tích lại toàn bộ lịch sử 24 giờ để tối ưu ngưỡng phân vị (`p99–p99.99`) theo F1, huấn luyện lại mô hình Spark MLlib (`RandomForest`/`GBT`) và đánh giá độ chính xác định kỳ. Kho HDFS Parquet kết hợp Batch Layer cho phép lưu trữ rẻ, bất biến và chạy lại bất kỳ lúc nào. Nhược điểm lớn nhất của Lambda truyền thống là phải viết 2 bộ code khác nhau — nhóm đã khắc phục hoàn toàn bằng cách **dùng chung duy nhất 1 module `streaming/rules.py` và 1 module `batch/ml.py`** cho cả hai tầng.

**2. Hệ thống phát hiện gian lận bằng luật cứng (Rule-Based) hay Machine Learning?**
> **Trả lời:** Hệ thống dùng mô hình **lai (Hybrid: 4 Luật Spark + Spark MLlib)** chạy song song trong Speed Layer:
> - **4 luật thời gian thực (`streaming/rules.py`):** `amount` (ngưỡng F1-tuned), `burst`, `smurfing`, `relay` — cho độ giải thích rõ ràng và Precision cực cao (`98.1%`).
> - **Spark MLlib (`batch/ml.py`):** Batch Layer định kỳ huấn luyện `RandomForestClassifier` và `GBTClassifier` trên **11 đặc trưng hành vi không rò rỉ nhãn**, xuất `PipelineModel` thắng cuộc xuống HDFS `/pigdata/models/fraud_ml`; Speed Layer nạp lại mỗi 15 phút (`ModelCache`) chạy ở Query thứ 5 (`ml`) giúp bắt thêm các biến thể lách ngưỡng cứng (nâng Incident Recall từ `89.4% → 100%`, F1 `93.5% → 95.8%`). Cả hai đều được chấm `Precision / Recall / F1` trực tiếp so với nhãn chuẩn `is_injected`.

**3. Có bị gian lận dữ liệu (Data Leakage) khi dùng cờ `is_injected` không?**
> **Trả lời:** Không ạ. Trong `streaming/rules.py`, cả 4 luật chỉ lọc/tính toán thuần túy trên các trường quan sát được (`amount`, `timestamp`, `sender`, `receiver`, `type`, `price`), tuyệt đối không dùng `is_injected` hay `fraud_pattern` làm điều kiện phát hiện. Cờ `is_injected` chỉ dùng cho 2 mục đích hợp lệ: (1) đánh giá Precision/Recall/F1, và (2) trong `batch/jobs.py:fit_thresholds()` đóng vai trò tập lịch sử đã xác minh (tương đương case đã được đội kiểm toán ngân hàng gắn nhãn) để hiệu chỉnh ngưỡng.

**4. Tại sao không có luật phát hiện rút cạn số dư như bài toán PaySim?**
> **Trả lời:** Vì hai nguồn thời gian thực là Binance `@trade` và Bitcoin mempool **không cung cấp số dư tài khoản** (`oldbalance`, `newbalance`). Mọi luật đều phải xây dựng từ hành vi quan sát được trên luồng giao dịch (giá trị đột biến, tần suất dồn dập, chia nhỏ đồng đều, chuyển tiếp dây chuyền).

**5. Tỷ lệ ~2% gian lận có thực tế không?**
> **Trả lời:** Thực tế tỷ lệ gian lận tài chính thường `<0.1%`, và nhóm đã thừa nhận rõ trong mục Limitations của báo cáo. Nhóm chọn ~2% (`4 ev/s` trên nền ~200 ev/s) vì nếu để 0.01%, trong buổi demo 5–10 phút gần như không có vụ gian lận nào xuất hiện để đo Recall. Tỷ lệ 2% đủ nhỏ để không làm lệch tải cụm nhưng đủ dày để đánh giá thống kê cả 4 luật.

**6. Tại sao phải kết hợp cả Binance lẫn Blockchain? Dùng 1 nguồn không đủ à?**
> **Trả lời:** Hai nguồn đại diện cho hai dạng dữ liệu tài chính bổ sung cho nhau: **Binance** tạo vận tốc rất cao (`100–700 ev/s`, 20 loại tài sản có giá biến động liên tục) dùng để thử thách khả năng chịu tải Kafka/Spark và F1-tuning ngưỡng `amount` theo từng tài sản; còn **Blockchain (Bitcoin)** có cấu trúc đồ thị chuyển tiền ví-tới-ví (`sender → receiver`) với nhiễu UTXO thật (sàn rút tiền hàng loạt, 37% tiền thừa tự trả) dùng để kiểm chứng 3 luật hành vi `burst`, `smurfing`, `relay`.

**7. Nếu lúc bảo vệ mất Internet hoàn toàn thì hệ thống có trình diễn được không?**
> **Trả lời:** Chạy bình thường ạ. Hệ thống có 3 tầng dự phòng: (1) phát lại dữ liệu thật đã lưu trong HDFS bằng `batch/replay.py --shift-to-now`, (2) phát lại file CSV cục bộ `data/paysim_sample.csv` qua `python -m ingestion --source paysim`, và (3) Dashboard tự chuyển sang chế độ `snapshot` từ `serving/snapshot.json` ngay cả khi chưa bật Docker.

**8. Đồ án này xử lý dữ liệu thật hay dữ liệu giả?**
> **Trả lời:** Là mô hình **lai có kiểm soát (Hybrid)**: ~98% là sự kiện trực tuyến thật 100% từ Binance và mạng Bitcoin toàn cầu (đã kiểm chứng soak test 1.32 triệu sự kiện trong 13+ giờ), trộn với ~2% chuỗi gian lận tổng hợp có nhãn chuẩn để đo được chất lượng phát hiện một cách định lượng.

---

### Nhóm B · Ingestion, WebSocket, UTXO & Fraud Injector (Câu 9–15)

**9. Khi sàn Binance ngắt kết nối WebSocket (ví dụ giới hạn 24h) thì producer có bị chết không?**
> **Trả lời:** Không ạ. `ingestion/sources/ws.py` bắt ngoại lệ mạng, tự xoay sang mirror dự phòng (`stream.binance.com:9443` ↔ `data-stream.binance.vision`), thử kết nối lại theo exponential backoff `1s → 2s → 4s → 8s → 16s → tối đa 30s`, bật `ping_interval=20` để phát hiện kết nối treo, và Docker còn đặt `restart: unless-stopped`.

**10. Trên Binance, tại sao `data["m"] == True` lại gán là `trade_sell`?**
> **Trả lời:** Trong tài liệu Binance `@trade` stream, cờ `m` có nghĩa *"Is the buyer the market maker?"*. Khi người mua là **maker** (đặt lệnh giới hạn chờ sẵn trên sổ lệnh), thì người chủ động đẩy lệnh khớp vào sổ (taker) chính là **người bán** → gọi là `trade_sell`. Ngược lại `m == False` là `trade_buy`.

**11. Một giao dịch Bitcoin có 10 đầu ra thì hệ thống tạo ra 1 hay 10 `Event`? Tại sao?**
> **Trả lời:** Tạo tối đa **10 `Event`** (chính xác là 1 `Event` cho mỗi đầu ra có địa chỉ `addr`, bỏ qua đầu ra `OP_RETURN` không có địa chỉ), với `event_id = blockchain:<hash>:<n>`. Lý do là mô hình UTXO của Bitcoin có thể trả tiền cho nhiều người nhận khác nhau trong cùng 1 giao dịch; tách fan-out từng đầu ra cho phép các luật `amount`, `smurfing`, `relay` kiểm tra chính xác từng khoản chuyển tới từng ví nhận.

**12. Giải thích cơ chế cân bằng tỷ lệ 4 kịch bản trong Fraud Injector.**
> **Trả lời:** Vì một vụ `burst` phát trung bình 20 sự kiện còn `large_amount` chỉ phát 1 sự kiện, nếu chọn đều 25% số vụ thì `burst` sẽ chiếm >55% tổng sự kiện. Nhóm đặt trọng số chọn vụ việc `incident_weight = event_share / avg_events` (`0.25/1`, `0.35/20`, `0.25/10`, `0.15/5`) kết hợp bộ lập lịch cộng dồn tín chỉ (Deficit/Credit Round-Robin trong `injector.py:206–211`), bảo đảm tỷ lệ **số sự kiện** hội tụ đúng `burst 35%`, `large_amount 25%`, `smurfing 25%`, `rapid_relay 15%` ngay cả trong phiên chạy ngắn.

**13. Vì sao trong `Event.__post_init__` lại có điều kiện `isinstance(self.timestamp, bool)`?**
> **Trả lời:** Vì trong Python kiểu `bool` kế thừa từ `int` (`issubclass(bool, int) == True`), nên `isinstance(True, int)` trả về `True`. Nếu không chặn tường minh, một payload lỗi truyền `"timestamp": true` sẽ lọt qua bước kiểm tra và trở thành mốc `1 ms` năm 1970, làm hỏng phân vùng HDFS!

**14. Tại sao `paysim.py` dùng `time.monotonic()` thay vì `time.sleep(1 / rate)`?**
> **Trả lời:** Dùng `sleep(interval)` không trừ đi thời gian CPU đọc CSV và gửi Kafka nên tốc độ thực luôn chậm hơn `--rate` (trôi tốc độ). Cộng dồn mốc thời gian mục tiêu `next_at += 1/rate` bằng `time.monotonic()` tự bù thời gian xử lý và không bị lỗi nếu đồng hồ hệ thống (wall-clock) nhảy do đồng bộ NTP.

**15. Tại sao dùng `asyncio` + `aiokafka` thay vì tạo nhiều thread Python?**
> **Trả lời:** Công việc ở tầng Ingestion là **I/O-bound** (chờ gói tin WebSocket và chờ ACK mạng từ Kafka). `asyncio` xử lý hàng nghìn sự kiện/giây trên một event loop đơn luồng, tốn rất ít RAM (~40–50 MB/container), tránh chi phí context-switch và GIL của đa luồng Python.

---

### Nhóm C · Kafka KRaft, Partitioning, ISR & Định lý CAP (Câu 16–22)

**16. Tại sao không đẩy thẳng từ Python WebSocket vào Spark Streaming mà phải qua Kafka?**
> **Trả lời:** Kafka thực hiện 4 vai trò sống còn: (1) **tách biệt tốc độ** (decoupling & backpressure) khi Binance tăng đột biến lên 700 ev/s; (2) **phân phát đa tiêu thụ (fan-out)** cho phép cả `hdfs-sink` lẫn `speed-layer` cùng đọc 1 luồng duy nhất mà không phải mở gấp đôi kết nối WebSocket; (3) **lưu trữ bền vững có offset** làm nền tảng cho Checkpoint recovery của Spark; (4) **chia tải song song** theo partition cho nhiều Spark executor.

**17. Giải thích hàm `partition_key(event)` trong `ingestion/producer.py`. Nếu dùng `sender` cho tất cả nguồn thì chuyện gì xảy ra?**
> **Trả lời:** Nếu dùng `sender` cho Binance, vì chỉ có 20 cặp giao dịch mà riêng `BTCUSDT` và `ETHUSDT` đã chiếm ~57% lưu lượng, toàn bộ lưu lượng đó bị dồn vào 1–2 partition gây **partition skew** (1 executor quá tải, executor khác ngồi chơi). Tách nhánh: `binance → event_id` giúp rải đều tuyệt đối (`34.1% / 32.5% / 33.4%`), còn `blockchain / injector / paysim → sender` bảo đảm mọi giao dịch của cùng 1 ví đi vào đúng 1 partition theo đúng thứ tự thời gian.

**18. Kafka KRaft khác gì Kafka + ZooKeeper? Cụm 3 broker chịu chết được tối đa bao nhiêu broker?**
> **Trả lời:** KRaft thay thế ZooKeeper bằng giao thức đồng thuận Raft nhúng ngay trong các broker (`KAFKA_PROCESS_ROLES: broker,controller`). Theo nguyên lý Quorum $2f + 1$, cụm 3 broker chịu chết tối đa **$f = 1$ broker** (còn 2/3 controller vẫn đạt đa số bầu leader). Nếu chết 2/3 broker thì mất quorum, cụm khóa bầu leader để tránh split-brain.

**19. Ở cấu hình HA (`3 brokers, RF=2, min.insync.replicas=2`), nếu 1 broker chết thì chuyện gì xảy ra với bên đọc và bên ghi? (CÂU HỎI BẪY CỰC ĐẮT!)**
> **Trả lời:**
> - **Bên đọc (Spark `hdfs-sink` & `speed-layer`):** Không mất bất kỳ bản ghi nào đã commit, vì mỗi partition có 2 bản sao trên 2 broker khác nhau → bản sao còn sống được bầu làm leader và Spark đọc tiếp bình thường.
> - **Bên ghi (Producer với `enable_idempotence=True` → `acks=all`):** Các partition bị ảnh hưởng lúc đó chỉ còn `ISR = 1 < min.insync.replicas = 2`, nên Kafka từ chối ghi tạm thời (`NotEnoughReplicas`) để **đảm bảo tính nhất quán tuyệt đối — không bao giờ ghi bản ghi đơn lẻ có nguy cơ mất (ưu tiên CP trong định lý CAP)**.
> - **Nếu muốn vừa chịu chết 1 broker vừa KHÔNG gián đoạn ghi (High Availability + Zero Data Loss):** Chỉ cần tăng `KAFKA_REPLICATION_FACTOR=3` (giữ `min.insync.replicas=2`) trên cụm 3 broker — khi 1 broker chết vẫn còn `ISR = 2 >= 2`.

**20. `enable_idempotence=True` đảm bảo Exactly-Once ở phạm vi nào?**
> **Trả lời:** Nó đảm bảo **Exactly-Once phía Producer trên từng Partition** (khử trùng bản ghi khi mạng lag làm producer tự gửi lại). Để đạt **End-to-End Effectively-Once** trên toàn pipeline, nhóm kết hợp thêm **HDFS Checkpoint** ở Spark (tránh mất dữ liệu khi Spark crash) và **Idempotent Upsert** theo `alert_id` / `doc_id` ở Elasticsearch (khử trùng khi Spark chạy lại micro-batch).

**21. Vì sao trong `docker-compose.yml` đặt `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`?**
> **Trả lời:** Để chặn việc một client gõ nhầm tên topic vô tình tạo topic rác chỉ có 1 partition và `RF=1`. Thay vào đó, hàm `ensure_topic()` trong `ingestion/producer.py` chủ động tạo đúng topic `transactions` với số partition (`3` hoặc `6`) và hệ số nhân bản (`1` hoặc `2`) chuẩn hóa.

**22. Tại sao đặt `linger_ms=20` trong `EventProducer`?**
> **Trả lời:** Thay vì gửi từng gói TCP rời rạc cho từng sự kiện (tốn syscall và header mạng), producer gom các sự kiện trong 20 ms thành một batch rồi gửi 1 lần — tăng mạnh thông lượng mà chỉ đánh đổi độ trễ cực nhỏ (0.02 giây so với độ trễ p50 ~7–14 giây của cả pipeline).

---

### Nhóm D · Spark Structured Streaming, Watermark, State Store & 4 Luật (Câu 23–32)

**23. Tại sao phải tách Speed Layer thành 4 Streaming Queries thay vì 1 query duy nhất?**
> **Trả lời:** Vì 3 lý do kỹ thuật của Spark Structured Streaming:
> 1. `window_alerts` dùng **`outputMode("update")`** để phát cảnh báo ngay lập tức (tránh chờ 5p cửa sổ + 2p watermark = 7 phút của `append` mode).
> 2. `relay_alerts` (stream-stream self-join) **bắt buộc `outputMode("append")`** vì Spark không hỗ trợ `update` mode cho phép nối hai luồng.
> 3. `amount_alerts` cần nạp lại bảng ngưỡng động `ThresholdCache` bên trong `foreachBatch` mỗi 5 phút mà không phải khởi động lại query. Ngoài ra, tách 4 query giúp mỗi luật có checkpoint và tiến độ độc lập.

**24. Watermark 2 phút hoạt động thế nào? Nếu sự kiện xảy ra cách đây 3 phút mới tới Kafka thì sao?**
> **Trả lời:** Spark lấy mốc `max_event_time` lớn nhất từng quan sát trừ đi 2 phút làm ngưỡng watermark $W$. Sự kiện đến trễ 3 phút có `event_time < W` nên sẽ bị loại bỏ khỏi cửa sổ stateful (`window`, `relay`) — đổi lại, Spark biết chắc các cửa sổ kết thúc trước $W$ không thay đổi nữa và **xóa chúng khỏi State Store**, bảo đảm Speed Layer chạy 24/7 không bao giờ bị tràn RAM (OOM). Lưu ý: dữ liệu trễ vẫn được `hdfs-sink` lưu đầy đủ xuống HDFS và được Batch Layer xử lý chính xác ở lượt chạy tiếp theo!

**25. Trong `relay_alerts`, nếu giao dịch `A` ở `10:00:00` và `B` ở `10:00:50` (cách nhau 50s ≤ 60s), nhưng `B` bị trễ mạng 1 phút 30 giây mới tới thì có khớp được không?**
> **Trả lời:** **Có khớp được ạ!** Vì watermark là `2 phút` (> 1 phút 30 giây), nên ở thời điểm `10:02:20` thì $W = 10:00:20$. Bản ghi `B` có `event_time = 10:00:50 >= W` nên được nhận; và trong State Store của vế `a`, Spark chỉ xóa các bản ghi có `a_event_time < W - 60s = 09:59:20` nên bản ghi `A` (`10:00:00`) vẫn đang nằm trong State Store → phép nối khớp bình thường!

**26. Tại sao trong `window_alerts` lại dùng `approx_count_distinct` thay vì `countDistinct`, và dùng `stddev_pop` thay vì `stddev_samp`?**
> **Trả lời:**
> - Exact `countDistinct` không được hỗ trợ trên streaming aggregation của Spark vì cần lưu toàn bộ danh sách giá trị duy nhất vào State Store gây bùng nổ bộ nhớ; `approx_count_distinct` dùng thuật toán **HyperLogLog++** với bộ nhớ O(1).
> - `stddev_pop` chia cho $N$ nên luôn trả `0.0` khi nhóm mới có 1 sự kiện, tránh giá trị `NaN`/`null` của `stddev_samp` (chia $N - 1$).

**27. Làm sao `burst` phân biệt được kẻ tấn công spam giao dịch với một giao dịch rút tiền hàng loạt của sàn Bitcoin?**
> **Trả lời:** Giao dịch batch payout của sàn trên Bitcoin có 30–100 đầu ra nhưng tất cả được sinh từ **cùng 1 giao dịch gốc nên có cùng 1 `timestamp`** (`n_times = 1`). Luật `burst` yêu cầu đồng thời `n_events >= 15` **VÀ** `n_times >= 5` (tối thiểu 5 mốc thời gian khác nhau), loại sạch giao dịch rút hàng loạt của sàn và đạt **100% Precision** thực nghiệm!

**28. Vì sao `smurfing` dùng `CV = std / avg <= 0.10` thay vì dùng độ lệch chuẩn `std <= 0.01`?**
> **Trả lời:** Vì `std` phụ thuộc đơn vị tiền tệ (`0.01 BTC` khác hoàn toàn `0.01 VND` hay `0.01 USD`). Hệ số biến thiên `CV = σ / μ` là đại lượng **không thứ nguyên (scale-invariant)**, đo chính xác mức độ "chia nhỏ các khoản gần bằng nhau" bất kể quy mô giao dịch là 0.09 BTC hay 9,000 USD. Đồng thời nhóm bọc `when(avg_amount > 0, ...)` để chống chia cho 0 khi gặp giao dịch bụi 0 BTC.

**29. Trong `relay_alerts`, vì sao phải thêm điều kiện `sender != receiver` và `b_receiver != a_sender`?**
> **Trả lời:** Thực nghiệm trên mạng Bitcoin cho thấy **~37% đầu ra là tiền thừa trả về chính địa chỉ ví gửi** (`sender == receiver`). Không lọc điều kiện này sẽ khiến 1 giao dịch bình thường tự nối với chính ví gửi gây bão cảnh báo giả. Còn `b_receiver != a_sender` loại bỏ các giao dịch chuyển qua-lại (ping-pong) giữa 2 ví, chỉ giữ chuỗi chuyển tiếp sang ví thứ 3 (`A → B → C`).

**30. Giải thích cách `alert_id` chống trùng lặp cửa sổ trượt và cách `upsert_only` giữ nguyên `latency_ms`.**
> **Trả lời:** Cửa sổ 5 phút trượt mỗi 1 phút khiến 1 chuỗi `burst` nằm trong 5 cửa sổ chồng lấn. Nhóm băm `alert_id = sha1(rule | entity | first_event_ms)` (bỏ `window_start`) nên cả 5 cửa sổ sinh ra đúng **1 `alert_id`**. Khi `AlertSink` ghi vào ES bằng `update` + `upsert` với `upsert_only=("detected_at", "latency_ms")`, lần đầu tiên ES chèn đủ mọi trường; các lần cập nhật sau ES chỉ tăng `n_events` và `amount_total`, giữ nguyên mốc `detected_at` và `latency_ms` của lần phát hiện đầu tiên.

**31. Tại sao phải chỉnh `--shuffle-partitions 4` (Dev) / `6` (HA) thay vì để mặc định `200` của Spark?**
> **Trả lời:** Mặc định `200` phù hợp cho job batch terabyte trên cụm lớn. Với streaming micro-batch 10 giây trên 2–4 core, `200` partition tạo ra 200 task li ti và 200 state store file trên HDFS ở mỗi micro-batch, gây overhead lập lịch cực lớn và làm tăng độ trễ gấp nhiều lần. Đặt `4–6` partition vừa khớp số core giúp micro-batch chạy gọn dưới 1–2 giây.

**32. Tại sao dùng `F.broadcast(thresholds)` trong `amount_alerts`?**
> **Trả lời:** Bảng ngưỡng chỉ có ~22 dòng (~2 KB). Bọc `broadcast()` ép Spark gửi bản sao bảng nhỏ này thẳng xuống RAM mỗi Executor để chạy **BroadcastHashJoin**, loại bỏ hoàn toàn bước Shuffle dữ liệu luồng giao dịch qua mạng!

---

### Nhóm E · HDFS, Parquet, Batch Layer, F1-Tuning & Replay (Câu 33–38)

**33. Tại sao lưu HDFS dạng Parquet phân vùng `date/hour` theo `event_time` (UTC) mà không dùng JSON hoặc giờ hệ thống?**
> **Trả lời:**
> - **Parquet vs JSON:** Parquet lưu theo cột và nén Snappy nên nhẹ hơn nhiều lần, hỗ trợ **Column Pruning** (chỉ đọc đúng cột cần dùng) và **Predicate Pushdown** (bỏ qua Row Group ngoài khoảng thời gian).
> - **`event_time` UTC vs giờ hệ thống:** Nếu phát lại dữ liệu cũ hoặc hệ thống bị trễ, dùng giờ hệ thống sẽ nhét nhầm giao dịch hôm qua vào thư mục hôm nay, làm sai lệch báo cáo theo giờ và phá hỏng **Partition Pruning** trong `batch/jobs.py:load_events()`.

**34. Bài toán "Small Files" trên HDFS là gì và nhóm xử lý thế nào?**
> **Trả lời:** HDFS NameNode lưu metadata của mọi file và block trong RAM (~150 bytes/object). Nếu streaming sink ghi mỗi 1 giây, một ngày sẽ sinh hàng trăm nghìn file vài KB gây đầy RAM NameNode và chậm lúc đọc Batch. Nhóm giảm thiểu bằng cách đặt trigger `hdfs-sink` là **`30 seconds`** (`maxOffsetsPerTrigger=200,000`), gom hàng nghìn sự kiện vào mỗi file Parquet; ở quy mô production có thể thêm job compaction gộp file cuối ngày.

**35. Tại sao bỏ ngưỡng cố định `p99.5` để chuyển sang F1-tuning trên `[0.99, 0.995, 0.999, 0.9995, 0.9999]`?**
> **Trả lời:** Khối lượng giao dịch crypto có phân bố đuôi rất nặng (heavy-tailed). Thực nghiệm trên 233,239 sự kiện trong HDFS cho thấy ngưỡng `p99.5` cố định sinh **1,156 cảnh báo giả trong 1 giờ** (Precision còn `56.1%`). Khi chấm F1 từng ứng viên trên từng `asset` riêng biệt (chỉ lấy phân vị từ giao dịch sạch `~is_injected`, nếu hòa ưu tiên ngưỡng cao hơn), cảnh báo giả trên luồng live 15s giảm từ **`10 → 0`** và F1 tổng tăng từ **`85.8% → 96.7%`**.

**36. Tại sao độ chính xác (Precision / Recall) giữa Speed Layer (`LiveScore`) và Batch Layer (`batch_view`) có thể hơi lệch nhau một chút?**
> **Trả lời:** Có 3 nguyên nhân hoàn toàn tự nhiên của kiến trúc Lambda:
> 1. **Phạm vi thời gian:** `LiveScore` cộng dồn trong RAM từ lúc bật job Speed Layer, còn Batch Layer tính trên cửa sổ tròn 24 giờ từ kho HDFS.
> 2. **Dữ liệu trễ quá Watermark:** Sự kiện trễ quá 2 phút bị Speed Layer bỏ qua nhưng vẫn nằm trong HDFS nên Batch Layer tính đủ.
> 3. **Cập nhật ngưỡng:** Batch Layer đánh giá bằng bộ ngưỡng F1 mới nhất vừa tính xong, trong khi Speed Layer có thể đang chạy bộ ngưỡng trước đó (tối đa 5 phút trễ trước khi `ThresholdCache` nạp lại).

**37. Khi chạy `batch/replay.py`, tại sao bắt buộc phải có cờ `--shift-to-now` nếu muốn đẩy dữ liệu cũ vào Speed Layer?**
> **Trả lời:** Vì Speed Layer chạy Watermark 2 phút dựa trên `event_time`. Nếu phát lại dữ liệu từ hôm qua mà giữ nguyên `timestamp` cũ, `event_time` nhỏ hơn mốc watermark hiện tại rất xa → Spark sẽ loại bỏ toàn bộ ở các luật có trạng thái (`window_alerts`, `relay_alerts`). Cờ `--shift-to-now` cộng bù `now - max(timestamp)` và gắn hậu tố `#replay-<run>` vào `event_id` để Speed Layer coi đó là luồng tươi mới.

**38. Tại sao `batch/run.py` vừa ghi bảng ngưỡng lên Elasticsearch vừa ghi append xuống HDFS `/pigdata/thresholds`?**
> **Trả lời:** Elasticsearch index `thresholds` ghi đè theo `_id = asset` để Speed Layer và Dashboard đọc tức thời bộ ngưỡng **hiện hành**; còn HDFS `/pigdata/thresholds` ghi nối đuôi kèm `run_at` để lưu **lịch sử kiểm toán (audit trail)** xem ngưỡng của `BTCUSDT` thay đổi ra sao qua từng giờ/ngày biến động thị trường.

---

### Nhóm F · Elasticsearch, Dashboard, Kubernetes, Mở rộng & Chịu lỗi (Câu 39–45)

**39. Tại sao trong `serving/es.py` phải khai báo explicit mapping `keyword` thay vì để Elasticsearch tự suy diễn kiểu dữ liệu?**
> **Trả lời:** Mặc định ES tạo kiểu `text` (dùng Inverted Index tách từ) cho mọi chuỗi mới. Khi chạy aggregation `terms` (tìm Top ví gian lận, đếm theo `rule`, theo `source`) hoặc `sort`, ES cần cấu trúc **Doc Values** của kiểu `keyword`. Explicit mapping đảm bảo tốc độ aggregation mili-giây và đúng định dạng `epoch_millis` cho cột thời gian.

**40. Tại sao không dùng Kibana mà lại viết riêng Dashboard (`serving/dashboard.py`) kết hợp Grafana?**
> **Trả lời:** Kibana rất nặng (>1 GB RAM), dễ làm quá tải máy cá nhân 6–8 GB RAM khi chạy chung với Kafka + HDFS + Spark + ES. Dashboard tự xây dựng thuần Python stdlib chỉ ngốn ~30 MB RAM, tối giản, ít chữ, tập trung đúng 4 khối thông số giám sát gian lận (đạt 0 lỗi trên `impeccable detect`), đồng thời vẫn tích hợp **Grafana auto-provisioned** (~180 MB RAM) để đáp ứng chuẩn công cụ observability công nghiệp.

**41. Trên Kubernetes, tại sao Kafka & HDFS dùng `StatefulSet`, Spark Worker dùng `Deployment`, còn Batch Layer dùng `CronJob`?**
> **Trả lời:**
> - **Kafka & HDFS có trạng thái đĩa và cần định danh mạng cố định** (`kafka-0.kafka-headless...`, ổ PVC gắn riêng từng pod) → dùng `StatefulSet` + `Headless Service`.
> - **Spark Worker, Producers, Dashboard là stateless** (tắt bật thay thế tự do, dễ tăng `replicas`) → dùng `Deployment` kèm `PodDisruptionBudget (minAvailable: 1)` và `podAntiAffinity`.
> - **Batch Layer chỉ chạy định kỳ 1 tiếng/lần** → dùng `CronJob` (`0 * * * *`, `concurrencyPolicy: Forbid`) để không giữ RAM lãng phí suốt 58 phút nhàn rỗi.

**42. Tại sao tăng từ 1 core lên 6 cores (gấp 6 lần) nhưng thông lượng tăng `2.71×` chứ không phải `6×`?**
> **Trả lời:** Theo **Định luật Amdahl** ($S(p) = \frac{1}{(1 - f) + f / p}$), trên tập 40,000 sự kiện (chỉ mất 1.5–4 giây), phần công việc tuần tự không song song hóa được (Catalyst lên kế hoạch truy vấn, phân phối task, gom kết quả về Driver, I/O metadata Parquet) chiếm một tỷ lệ cố định đáng kể. Khi nâng tải lên lớn hơn (`80,000` sự kiện ở mức `8×`), chi phí cố định được dàn trải nên thông lượng hiệu dụng tăng mạnh lên **`32,135 ev/s`**.

**43. Hệ thống chứng minh "Zero Data Loss" (không mất dữ liệu khi gặp sự cố) như thế nào?**
> **Trả lời:** Nhờ 3 lớp kết hợp: (1) Kafka `RF=2` + `min.insync.replicas=2` + Producer idempotent; (2) Spark Structured Streaming ghi Write-Ahead Log offset vào **HDFS Checkpoint** (`offsets/` + `commits/`); (3) ghi Elasticsearch bằng idempotent `upsert` theo `alert_id`/`doc_id`. Trong thí nghiệm thực tế `scripts/benchmark_phase7.py`, nhóm dừng đột ngột Spark sau 4,000 sự kiện trong khi 8,000 sự kiện tiếp tục đổ vào; khi khởi động lại trên cùng checkpoint (phục hồi trong **`2.47s`**), hệ thống thu đủ **`12,000 / 12,000`** sự kiện duy nhất (`0` mất, `0` trùng) và khớp tuyệt đối **`21 / 21`** cảnh báo.

**44. Nếu Spark Driver bị chết thì điều gì xảy ra với `LiveScore` và với dữ liệu?**
> **Trả lời:** Vì `LiveScore` nằm trong RAM của Spark Driver nên bộ đếm lũy kế tức thời của phiên chạy mới sẽ đếm lại từ 0. Tuy nhiên: (1) **không mất dữ liệu hay cảnh báo** vì Kafka offset & state cửa sổ nằm bền trên HDFS Checkpoint và cảnh báo đã lưu trong ES `alerts`; (2) Docker (`restart: unless-stopped`) hoặc Kubernetes (`Deployment replicas: 1`) tự khởi động lại pod ngay; (3) Batch Layer luôn tính lại toàn bộ chỉ số lịch sử chính xác tuyệt đối từ kho HDFS Parquet.

**45. Nếu muốn mở rộng đồ án này lên mức Production của một ngân hàng / sàn giao dịch thật (100,000 ev/s), nhóm sẽ nâng cấp những gì?**
> **Trả lời:** Giữ nguyên hoàn toàn kiến trúc 6 chặng, chỉ cần 5 nâng cấp cấu hình/hạ tầng:
> 1. Chuyển Kafka sang `deploy/k8s/operators/strimzi-kafka.yaml` với `RF=3, min.insync.replicas=2` và tăng số partition lên `32–64`.
> 2. Bật **RocksDB State Store** cho Spark Structured Streaming để quản lý state cửa sổ trượt kích thước nhiều GB ngoài JVM heap (tránh GC pause).
> 3. Bổ sung **Schema Registry (Avro/Protobuf)** thay JSON để giảm 40–60% băng thông Kafka và quản lý tiến hóa schema.
> 4. Gắn thêm **Online ML Scoring** (ví dụ mô hình GBDT/Autoencoder huấn luyện trên Batch Layer, xuất ONNX/Spark MLlib rồi chạy song song như Query thứ 5 trong Speed Layer).
> 5. Bật bảo mật đầy đủ: Kafka SASL/TLS, Elasticsearch X-Pack TLS/RBAC, và hệ thống cảnh báo đẩy (Slack/PagerDuty/Webhook) nối từ index `alerts`.

**46. Trên slide ghi `5m` (nhiều khi đọc nhầm thành `5ms`) là gì? Tại sao lại chọn 5 phút để nạp ngưỡng và làm cửa sổ trượt?**
> **Trả lời:** Trước hết cần đính chính rõ đơn vị: trên slide là **`5m` = 5 phút (`5 minutes = 300 giây`), không phải `5ms` (5 mili-giây)**; trong toàn bộ code không có tham số nào là `5ms` (các mốc mili-giây thật chỉ là `linger_ms=20` của Kafka, `Δt=50–300ms` của `burst`, và `200–800ms` của `rapid_relay`). Con số **5 phút (`5m`)** xuất hiện ở 2 chỗ hoàn toàn có lý do kỹ thuật:
> 1. **`ThresholdCache` reload ngưỡng mỗi `300s` (`streaming/job.py:40`):** Vì Batch Layer chỉ chạy lại 1 giờ/lần (`3600s`), nếu Speed Layer gọi Elasticsearch ở mỗi micro-batch 10 giây sẽ gây 360 truy vấn thừa/giờ; còn nếu cache hẳn 1 giờ thì ngưỡng mới sẽ bị trễ quá lâu mới có hiệu lực. Chu kỳ **5 phút** chỉ tốn 12 request cực nhẹ/giờ mà vẫn cập nhật ngưỡng gần tức thì **không cần khởi động lại job Spark**.
> 2. **Cửa sổ trượt `5m / 1m` (`streaming/rules.py:53–54`):** Gom giao dịch của mỗi ví trong 5 phút trượt mỗi 1 phút giúp bắt trọn cả các đợt `burst`/`smurfing` rải chậm trong vài phút, đồng thời kết hợp `outputMode("update")` nên cảnh báo vẫn phát ngay sau 7–14 giây chứ **không phải đợi hết 5 phút**!

### Nhóm G · Machine Learning trên Spark MLlib (Câu 47–52)

**47. Tại sao đã có 4 luật Rule-Based đạt kết quả tốt rồi mà vẫn cần thêm Spark MLlib?**
> **Trả lời:** Luật cứng có ưu điểm giải thích được ngay lý do và Precision rất cao (`98.1%`), nhưng có điểm yếu cố hữu là **ranh giới bậc thang**: nếu kẻ gian biết luật `burst` cần `>= 15` giao dịch mà cố tình bắn `13` giao dịch, hoặc `relay` chỉ chuyển tiếp `93%` thay vì `>= 95%`, luật cứng sẽ bỏ lọt (Recall rớt xuống `89.4%` trong bài test có biến thể cận biên). Mô hình **Spark MLlib (`RandomForest`)** học tổ hợp đồng thời 11 đặc trưng hành vi nên bắt trọn cả các biến thể cận biên (Recall `100%`, F1 `95.8%`, AUC-PR `98.1%`). Chạy song song cả hai (Hybrid) giúp vừa giữ độ minh bạch của luật, vừa tăng độ phủ của ML.

**48. Tại sao trong `batch/ml.py` tuyệt đối CẤM đưa cột `source` hay `event_id` vào làm đặc trưng cho mô hình ML?**
> **Trả lời:** Vì toàn bộ sự kiện gian lận tiêm đều có `source == "injector"` và tiền tố `event_id = "injector:..."`. Nếu đưa `source` vào VectorAssembler, cây quyết định chỉ cần đúng 1 nhánh `if source == "injector" → fraud` là đạt 100% chính xác giả tạo — đây là lỗi **Data Leakage (rò rỉ nhãn)** nghiêm trọng nhất trong thực hành ML. Bộ `FEATURE_COLUMNS` của nhóm chỉ gồm 11 đại lượng hành vi quan sát được và có hẳn unit test `test_no_leakage_columns_in_features()` tự động khóa chặt không cho ai vô tình thêm `source`/`event_id`/`is_injected`.

**49. Tại sao khi chia tập Train/Test (80/20) trong `batch/ml.py` lại băm theo `incident_key` thay vì dùng `df.randomSplit([0.8, 0.2])`?**
> **Trả lời:** Một vụ `burst` có 20 giao dịch có đặc trưng rất giống nhau. Nếu dùng `randomSplit` ngẫu nhiên từng dòng, 16 giao dịch của vụ `burst` đó sẽ rơi vào tập Train và 4 giao dịch còn lại rơi vào tập Test → mô hình chỉ cần "nhớ mặt" chính vụ việc đó chứ không phải tổng quát hóa sang vụ mới (**Incident Leakage**). Băm theo `coalesce(incident_key, event_id)` bảo đảm toàn bộ 20 giao dịch của 1 vụ việc nằm trọn vẹn ở Train hoặc trọn vẹn ở Test.

**50. Dữ liệu gian lận chỉ chiếm ~2–3.5% (mất cân bằng lớp rất mạnh) thì xử lý thế nào trong Spark MLlib?**
> **Trả lời:** Nếu huấn luyện trực tiếp không cân bằng, mô hình chỉ cần đoán tất cả là `0` đã đạt 97% Accuracy nhưng Recall = `0%`. Nhóm dùng 3 biện pháp chuẩn: (1) gắn cột trọng số nghịch đảo `class_weight = min(neg / pos, 25.0)` vào `weightCol` của `RandomForestClassifier` và `GBTClassifier`; (2) đánh giá bằng **AUC-PR** (Area Under Precision-Recall Curve) và **Incident-level F1** thay vì Accuracy; (3) cho phép chỉnh ngưỡng xác suất `--ml-threshold 0.65` ở Speed Layer để kiểm soát tỷ lệ FP.

**51. Tại sao `sender_amount_cv` trong `batch/ml.py` phải kiểm tra điều kiện `sender_tx_count >= 2`?**
> **Trả lời:** Vì độ lệch chuẩn tổng thể `stddev_pop` trên đúng **1 giao dịch duy nhất** luôn bằng `0.0`! Nếu không chặn `count >= 2`, mọi ví chỉ giao dịch 1 lần (rất phổ biến trên Bitcoin thật vì ví HD tạo địa chỉ mới liên tục) đều nhận `CV = 0.0` giống hệt một vụ `smurfing` chia đều tiền, làm mô hình học sai đặc trưng! Khi đặt mặc định `CV = 1.0` cho ví 1 giao dịch, đặc trưng `sender_amount_cv` mới thực sự đo đúng hành vi chia nhỏ lặp lại.

**52. Speed Layer nạp mô hình MLlib do Batch Layer huấn luyện bằng cách nào mà không làm gián đoạn luồng trực tiếp?**
> **Trả lời:** Hoàn toàn tương tự cơ chế `ThresholdCache`: khi Batch Layer chạy xong mỗi giờ, nó ghi đè `PipelineModel` xuống HDFS `/pigdata/models/fraud_ml`. Bên trong Speed Layer, lớp `ModelCache` (`streaming/job.py`) kiểm tra thời gian bằng `time.monotonic()` mỗi **15 phút (`--model-refresh 900`)** để gọi `PipelineModel.load()` nạp mô hình mới nhất vào Query #5 (`ml`). Nếu hệ thống mới bật lần đầu chưa kịp có model trên HDFS, `ModelCache` trả về `None` và 4 luật Rule-Based vẫn chạy bình thường không hề lỗi.
