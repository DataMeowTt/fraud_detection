# Migrate local → AWS: danh sách task

Hạ tầng đã có sẵn (xem `terraform output` trong `infra/terraform`):

| Thành phần | Giá trị |
|---|---|
| Bucket | `fraud-detection-178735647078` |
| Iceberg warehouse | `s3://fraud-detection-178735647078/warehouse` |
| Glue | database `fraud`, 5 bảng Iceberg đã tạo (`infra/iceberg/create_tables.py`) |
| Athena | workgroup `fraud-detection` |
| ECR | `178735647078.dkr.ecr.ap-southeast-1.amazonaws.com/fraud-detection/<repo>` |
| stack-node | private IP `10.20.1.10`. Biến môi trường nằm trong `/etc/fraud/instance.env` trên máy (`PUBLIC_IP`, `PRIVATE_IP`, `WAREHOUSE`, `ATHENA_WORKGROUP`, …) |

Nguyên tắc:
- Không còn ClickHouse ở đâu cả.
- Không có `run_id`: mỗi lần chạy generator phải bắt đầu ở một ngày mô phỏng khác.
- Trên AWS không dùng access key. Mọi container lấy credentials từ instance role.

---

## 1. Flink job (`real-time/flink-jobs`)
- [x] **Thêm dependency** `iceberg-flink-runtime-1.20` và `iceberg-aws-bundle` (Iceberg 1.7 trở lên, ghim version cụ thể). Shade vào jar, hoặc copy vào `/opt/flink/lib` trong image.
  > Iceberg `1.9.2`, scope `provided`; jar nằm trong `/opt/flink/lib` của image (mục 2) vì shade sẽ cộng ~145 MB vào jar job. Cần thêm `hadoop-client-api`/`hadoop-client-runtime` `3.4.2` (iceberg-flink dùng class `Configuration` của Hadoop). `xgboost4j` được exclude Kryo 5 (trùng package với Kryo của Flink).
- [x] **Catalog dùng chung:** `GlueCatalog` + `S3FileIO`, warehouse và region đọc từ env (`WAREHOUSE`, `AWS_REGION`). Không cấu hình endpoint hay access key.
  > `aggregator/sink/IcebergSink.java`. Database lấy từ `GLUE_DATABASE` (mặc định `fraud`).
- [x] **`decision_transactions`:** thay `ClickHouseSink` ([DecisionAggregatorJob.java:100](../real-time/flink-jobs/decision-aggregator/src/main/java/com/frauddetection/aggregator/DecisionAggregatorJob.java#L100)) bằng `FlinkSink.forRowData(...)` ghi vào `fraud.decision_transactions`. Map `FraudDecision` sang 12 cột, timestamp ở UTC độ chính xác micro giây.
- [x] **`enriched_transactions`:** thay `ClickHouseSink.enriched()` bằng sink ghi `fraud.enriched_transactions`. **Thêm `produced_at`** (cột này dùng để phân vùng).
- [x] **`dlq_records`:** thay 2 `DlqClickHouseSink` bằng một sink Iceberg duy nhất ghi `fraud.dlq_records`. Giữ nguyên các sink ghi vào topic DLQ trên Kafka.
- [x] **`raw_transactions`:** thêm `KafkaSource` đọc topic `raw-transactions` (có nhãn), map sang schema `raw_transactions` rồi ghi `fraud.raw_transactions`. **Không nối nhánh này vào pipeline phát hiện gian lận.**
  > Format message (generator làm ở mục 5): đúng JSON gửi lên `transactions` (có `produced_at`) + `is_fraud`, `fraud_pattern`; không gửi warmup. Message hỏng bị log và bỏ qua. Consumer group `decision-aggregator-raw`.
- [x] **Cấu hình chung cho mọi sink:** `distributionMode(HASH)`, `writeParallelism(1–2)`, `upsert(false)`.
  > 2 writer cho decision/enriched/raw, 1 cho dlq.
- [ ] **Checkpoint:** giữ chu kỳ 60 giây. Thử `EXACTLY_ONCE` (để không có bản trùng) và đo p99 so với `AT_LEAST_ONCE`.
  > Chưa xong: code đã giữ 60 s, mặc định `EXACTLY_ONCE`, đổi bằng env `CHECKPOINT_MODE=AT_LEAST_ONCE` (không cần build lại). Phần **đo p99** cần chạy trên AWS nên để lại mục 10.
- [x] **ModelLoader:** bỏ MinIO, đọc `s3://<bucket>/models/model_detection.json` bằng AWS SDK (instance role). Xoá `minioadmin`/`minioadmin123` trong `ml-scoring.properties`.
  > Đọc `s3://$S3_BUCKET/$MODEL_KEY` (`S3_BUCKET` có sẵn trong `instance.env`, `MODEL_KEY` mặc định `models/model_detection.json`). AWS SDK lấy từ `iceberg-aws-bundle`.
- [x] **Dọn dẹp:** xoá dependency JDBC của ClickHouse, các class `ClickHouseSink` và `DlqClickHouseSink`, biến `CLICKHOUSE_URL`.
  > Xoá luôn `ClickHouseSinkTest` và dependency MinIO. `CLICKHOUSE_URL` còn ở dlq-tool, dashboard, `load-accounts.sh`, compose cũ: thuộc mục 4, 6, 8, 11.
- [x] **Test:** `RuleEngineTest` đang chờ quyết định BLOCK xuất hiện trong ClickHouse. Đổi sang đọc topic `fraud-alerts` (nối `FraudAlertSink`) hoặc Athena. Cách Athena sẽ cộng thêm độ trễ commit khoảng 60 giây vào kết quả đo.
  > Chọn `fraud-alerts`. Repo chưa có `FraudAlertSink` (chỉ có trong docs) nên đã viết mới: ghi mọi quyết định ALERT/BLOCK (không tính warmup) dạng JSON, key `tx_id`. Topic `fraud-alerts` được tạo ở mục 3.
- [x] *(Nên làm)* **Metric độ trễ cho Prometheus:** histogram `decided_at − kafka_at` trong `DecisionMerger`, để Grafana hiển thị độ trễ mà không cần SQL.
  > Histogram `decisionLatencyMs` (`DescriptiveStatisticsHistogram`, 10.000 mẫu gần nhất mỗi subtask, bỏ warmup). Trên Prometheus: `flink_taskmanager_job_task_operator_decisionLatencyMs{quantile="0.99"}`, mỗi subtask một series.
- [ ] **Kiểm chứng:**
  - `mvn test` xanh.
  - Job chạy khoảng 2 phút thì `warehouse/fraud.db/*/data/` có file Parquet.
  - Athena `SELECT count(*)` của cả 4 bảng đều lớn hơn 0.
  > Chưa xong: `mvn test` xanh (63 test), gồm `IcebergSinkTest` chạy job trên MiniCluster ghi cả 4 bảng vào bảng Iceberg cục bộ dựng từ schema + partition của `create_tables.py` rồi đọc lại. Phải chạy bằng **JDK 17** (`JAVA_HOME=$(/usr/libexec/java_home -v 17) mvn test`), giống image Flink; trên JDK 23+ Hadoop lỗi `getSubject is not supported`. Kiểm tra Parquet trên S3 và Athena cần stack chạy trên AWS: để lại mục 10.

## 2. Image và cấu hình Flink (`real-time/infra/flink`, compose)
- [ ] **Dockerfile:** thêm các jar Iceberg (nếu chưa shade), build `--platform linux/arm64`, push lên `fraud-detection/fraud-flink`.
  > Dockerfile xong và đã build arm64 local thành công: multi-stage (Maven JDK 17 build jar job → `flink:1.20-java17`), Iceberg 1.9.2 + Hadoop 3.4.2 trong `/opt/flink/lib`, jar job ở `/opt/flink/jobs/`, schema bake vào `/opt/flink/schemas/`. Build context là `real-time/` (thêm `real-time/.dockerignore`), nên compose local cũ (`build: ./flink`) không build được nữa (dọn ở mục 11).
  > **Chưa push**: push ECR là thay đổi trên AWS, chờ bạn duyệt. Lệnh: `AWS_PROFILE=fraud-detection infra/scripts/build-images.sh --push fraud-flink` (tag `latest` + commit).
- [x] **Jar của job phải có sẵn trên Flink khi máy khởi động**, vì `fresh_run` gọi `/jars` qua REST. Cách làm: cho script khởi động upload jar có sẵn trong image, hoặc cho `fresh_run` tự upload nếu thiếu.
  > Service one-shot `flink-jar-upload` trong compose (cùng image) chờ REST của JobManager rồi upload `/opt/flink/jobs/decision-aggregator.jar` nếu `/jars` chưa có. Không cần `start.sh`. Đã thử với JobManager local: lần 1 upload, lần 2 bỏ qua.
- [x] **`FLINK_PROPERTIES`:**
  - `state.checkpoints.dir: s3://<bucket>/flink/checkpoints`, `state.savepoints.dir: s3://<bucket>/flink/savepoints`.
  - Bỏ `s3.endpoint`, `s3.path.style.access`, `s3.access-key`, `s3.secret-key`.
  - `taskmanager.memory.process.size: 18g`, `jobmanager.memory.process.size: 2g`.
  > Trong `real-time/infra/aws/docker-compose.yml` (mục 9 bổ sung các service còn lại). Thêm `s3.endpoint.region: ${AWS_REGION}` (không phải endpoint, chỉ chỉ định region cho S3A). Bỏ `execution.checkpointing.mode`: job tự đặt theo `CHECKPOINT_MODE`.

## 3. Kafka
- [x] **Chạy 1 broker KRaft**, heap 2 GB.
  > `apache/kafka:4.1.0` trong `real-time/infra/aws/docker-compose.yml`, `CLUSTER_ID` cố định, dữ liệu ở volume `kafka-data`. Đã chạy thử local: broker healthy, `kafka-init` tạo đủ topic.
- [x] **Hai listener:**
  - `INTERNAL`: cho các container trên máy.
  - `EXTERNAL` cổng `9094`: advertised là `${PUBLIC_IP}:9094` (đọc từ `/etc/fraud/instance.env`).
  > `INTERNAL://kafka:19092`. Mọi container trên máy dùng `kafka:19092`.
- [x] **`create-topics.sh` và `TOPICS` trong `fresh_run.py`:** thêm `raw-transactions`.
  > Thêm luôn `fraud-alerts` (1 partition, cho `FraudAlertSink` ở mục 1). Broker đọc từ `KAFKA_BROKER` (compose AWS đặt `kafka:19092`). Thư mục AWS dùng symlink `aws/kafka/create-topics.sh` → `kafka/scripts/create-topics.sh` (`aws s3 sync` đi theo symlink).
- [x] **Retention:** đặt `retention.ms=7200000` (2 giờ) cho `transactions` và `raw-transactions`, nếu không ổ 40 GB sẽ đầy trong lần chạy 24 giờ.

## 4. Account pool và Redis
- [x] **`pool.py`:** khi seed thì ghi `s3://<bucket>/seed/accounts.parquet` và ghi đè bảng `fraud.accounts` bằng pyiceberg (`.overwrite()`). Chạy bằng profile `fraud-detection`. Role `local` hiện không có quyền ghi Glue/warehouse; nếu muốn dùng role này thì báo để mở thêm quyền.
  > Code ở `transaction-generator/src/infra/lake.py` (boto3 ghi parquet, pyiceberg `.overwrite()`); chạy `AWS_PROFILE=fraud-detection python -m src.generator.pool`. Đã thử offline: 20.000 dòng, ghi đè 2 lần vào bảng Iceberg có đúng schema `accounts` vẫn 20.000 dòng. Giữ role `local` như cũ, không sửa IAM.
  > **Chưa chạy lên AWS** (ghi S3 + Glue là thay đổi trên AWS, chờ bạn duyệt).
- [x] **`read_accounts()` của generator:** đọc từ `seed/accounts.parquet` thay vì ClickHouse.
- [x] **`redis/scripts/load-accounts.sh`:** đọc từ `seed/accounts.parquet` thay vì ClickHouse. Cần một container nhỏ có Python + pyarrow + boto3 để ghi vào Redis.
  > `load-accounts.sh` cài `pyarrow`, `boto3`, `redis` (ghim version) vào `python:3.12-slim` rồi chạy `load_accounts.py`; không cần ECR repo mới. Service `redis` + `redis-init` đã thêm vào compose AWS. Đã thử end-to-end bằng Docker với S3 giả lập (moto): nạp đủ 20.000 profile, đúng format hash cũ.

## 5. transaction-generator (chạy ở laptop)
- [x] **`KAFKA_BOOTSTRAP_SERVERS=<PUBLIC_IP>:9094`:** `up.sh stack` in ra IP này.
  > Mặc định trong `settings.py` đổi thành `localhost:9094`; README và compose của generator hướng dẫn đặt `<PUBLIC_IP>:9094`.
- [x] **`ground_truth_worker` ([main.py:74](../transaction-generator/src/main.py#L74)):** thay `insert_raw_transactions` (ClickHouse) bằng việc produce giao dịch kèm `is_fraud` và `fraud_pattern` lên topic `raw-transactions`.
  > Bỏ hẳn thread ground truth: vòng gửi chính gửi mỗi giao dịch (không phải warmup) lên `transactions`, rồi gửi cùng payload (cùng `produced_at`) kèm `is_fraud`, `fraud_pattern` lên `raw-transactions`. Đã kiểm tra payload bằng producer giả.
- [x] **`fresh_run.py`:**
  - `FLINK_URL=http://localhost:8081`, chạy qua `infra/scripts/tunnel.sh flink`.
  - **Bỏ `truncate_results`**, vì Iceberg giữ mọi lần chạy.
- [x] **Ngày bắt đầu mô phỏng:** mỗi lần chạy dùng một ngày khác, không chồng lên lần trước (trong `settings.py`).
  > Đồng hồ mô phỏng là hàm liên tục của thời gian thực (`SIM_EPOCH` 2026-01-01 tại `REAL_EPOCH` 2026-11-26, nhanh 1.440 lần, đúng tốc độ 1 tick/giây), lần chạy bắt đầu ở nửa đêm mô phỏng kế tiếp. Lần chạy sau luôn bắt đầu sau khi lần trước kết thúc, không cần lưu trạng thái hay gọi AWS. Đổi lại: ngày mô phỏng tăng khoảng 4 năm mỗi ngày thực (đến năm 9999 sau khoảng 5 năm thực).
- [x] **Dọn dẹp:** bỏ `clickhouse-connect`, `CLICKHOUSE_HOST` và `src/infra/clickhouse.py`.
- [x] **Báo cáo `latency.py`, `fraud_eval.py`:**
  - Chuyển sang Athena (`pyathena`, workgroup `fraud-detection`), cú pháp Trino.
  - Lọc theo khoảng thời gian mô phỏng của lần chạy.
  - Độ trễ chính tính bằng `decided_at − kafka_at`, vì `produced_at` lấy từ đồng hồ laptop và có cộng đường mạng.
  > Tham số `--start/--end` (khung mô phỏng, `main` in ra cuối lần chạy). Lọc thêm `produced_at` theo ánh xạ ngược sim→thực (−1 h/+6 h) để Athena chỉ đọc các phân vùng giờ của lần chạy, ở cả hai bảng khi JOIN. Chưa chạy thật trên Athena (bảng còn trống); đã kiểm tra SQL sinh ra và tham số được đổi về UTC (pyathena bỏ offset của datetime).
- [ ] **Model:** `aws s3 cp ml-training/data/model_detection.json s3://<bucket>/models/`.
  > Chưa chạy: upload lên S3 là thay đổi trên AWS, chờ bạn duyệt. Lệnh: `AWS_PROFILE=fraud-detection aws s3 cp ml-training/data/model_detection.json s3://fraud-detection-178735647078/models/model_detection.json`.

## 6. dlq-tool (`real-time/services/dlq-tool`)
- [x] **Ghi bản ghi bị drop:** [clickhouse.py](../real-time/services/dlq-tool/src/clickhouse.py) đang ghi vào ClickHouse `dlq_records`, và đây là nơi duy nhất lưu lại các bản ghi bị drop. Thay bằng append qua pyiceberg vào `fraud.dlq_records`. Commit phải xong **trước** khi commit offset, giống logic hiện tại ở [main.py:126](../real-time/services/dlq-tool/src/main.py#L126).
  > `src/clickhouse.py` → `src/iceberg.py` (`table.append`, một commit Iceberg cho mỗi bản ghi drop; drop hiếm). Lỗi append thì thoát mà không commit offset, như cũ. 19 test cũ xanh; đã thử append vào bảng Iceberg cục bộ dựng từ schema `dlq_records` của `create_tables.py`. Service `dlq-tool` đã thêm vào compose AWS (schema mount qua symlink `aws/schemas`).
- [ ] **Image:** build arm64, push lên `fraud-detection/dlq-tool`.
  > Đã build arm64 local (`infra/scripts/build-images.sh dlq-tool`), import được pyiceberg 0.9.1 / pyarrow 19. **Chưa push** (chờ bạn duyệt): `AWS_PROFILE=fraud-detection infra/scripts/build-images.sh --push dlq-tool`.

## 7. Grafana
- [x] **`datasources.yaml`:**
  - Bỏ ClickHouse.
  - Thêm plugin `grafana-athena-datasource`: region `ap-southeast-1`, catalog `AwsDataCatalog`, database `fraud`, workgroup `fraud-detection`, auth mặc định (instance role).
  - Giữ Prometheus `http://prometheus:9090`.
  > Grafana `11.6.0` trong compose AWS, cài `grafana-athena-datasource` (bản 3.4.2 lúc thử). Đã chạy thử local: provisioning đủ 2 datasource, 4 dashboard, 6 alert, không lỗi. Truy vấn Athena chưa chạy thật (cần instance role + dữ liệu, mục 10).
- [x] **Pipeline Health:** 4 panel độ trễ/thông lượng và alert "p99 > 1s" chuyển sang PromQL (cần metric ở mục 1). Panel "Top 20 Slowest" chuyển sang Athena.
  > P99 và "Decision Latency Percentiles" (p50/p95/p99/p99.9; histogram của Flink không xuất `max`) đọc `decisionLatencyMs`, lấy subtask tệ nhất. Throughput: in = `rate(kafka_topic_partition_current_offset{topic="transactions"})` (kafka-exporter), out = `numRecordsOutPerSecond` của `decision-merger`. Độ trễ giờ là `kafka_at → decided_at`. "Top 20 Slowest" dùng Athena, cũng tính theo `kafka_at`.
- [x] **Fraud Detection, DLQ:** 12 truy vấn chuyển sang cú pháp Trino (`count(*)`, `approx_percentile`, `CASE`, `$__timeFilter` theo plugin Athena, bảng `fraud.dlq_records`). Alert "DLQ spike" sửa tương tự.
  > Nhóm theo phút bằng `from_unixtime(floor(to_unixtime(failed_at)/60)*60)`. "Recovered"/"Recovery Rate" đổi `IN (subquery)` thành `LEFT JOIN` với các `tx_id` được quyết định trong cùng khung thời gian (lọc `produced_at` để không quét cả bảng). Alert "DLQ spike" chạy Athena mỗi phút (mỗi lần tính tối thiểu 10 MB, khoảng $0.07/ngày khi Grafana chạy).
- [x] **Refresh:** cả hai dashboard đổi `refresh` từ `10s` sang `1m`.
- [x] **`infra-resources.json`:** bỏ các panel metric của ClickHouse.
- [x] **Mật khẩu admin:** lấy từ SSM `/fraud-detection/grafana-admin-password`.
  > `real-time/infra/aws/start.sh` (fraud-deploy chạy nó thay cho `compose up`) đọc SSM ghi ra `secrets/grafana-admin-password`, Grafana đọc qua `GF_SECURITY_ADMIN_PASSWORD__FILE`. Role stack đã có `ssm:GetParameter` trên `/fraud-detection/*`.

## 8. Dashboard
**Tối ưu** (bắt buộc trước khi dùng Athena):
- [x] `sim_window()` và `/clock`: không quét toàn bảng nữa. Đọc min/max/count từ metadata của Iceberg (pyiceberg), tính một lần mỗi 60 giây rồi dùng chung.
  > `BE/lake_stats.py`: thống kê từng data file (số dòng, min/max `event_time` và `produced_at`) lấy từ manifest; manifest bất biến nên cache theo đường dẫn, mỗi 60 s chỉ đọc manifest list + manifest mới. Lần chạy hiện tại = dữ liệu sau khoảng trống thời gian mô phỏng > 6 h cuối cùng (giữa hai lần chạy luôn cách ≥ nửa ngày mô phỏng). Cũng cho ra khoảng `produced_at` của khung, nên mọi truy vấn lọc thêm cột phân vùng. Đã thử trên bảng Iceberg local: tách 2 lần chạy đúng, cache manifest tăng dần.
- [x] `unscored` ([overview.py](../dashboard/BE/routes/overview.py)): giới hạn câu con theo khung thời gian, hoặc lấy số liệu từ metric của dlq-tool.
  > Cả `dlq_records` (`failed_at`) và câu con `decision_transactions` (`produced_at`) giới hạn theo khoảng thời gian thực của khung ±10 phút; `IN (subquery)` đổi thành `LEFT JOIN`.
- [x] JOIN decision ⨝ raw: lọc khung thời gian ở **cả hai bảng** (`t.event_time` và `g.event_timestamp`).
- [x] `/transactions/{tx_id}`: truyền kèm `produced_at` để chỉ quét đúng 1 phân vùng giờ.
  > Tham số bắt buộc `?produced_at=` (FE truyền từ dòng alert). Lịch sử của tài khoản nguồn giới hạn trong 1 giờ thực trước đó (= 60 ngày mô phỏng).
- [x] Khung mặc định là "7 ngày mô phỏng" thay cho "cả lần chạy".
  > Mặc định 10080 phút ở cả BE và FE; nút "Whole run" vẫn giữ (khung lớn có thể chạm ngưỡng 2 GB của workgroup).
- [x] Refresh của FE đổi từ 10.000 thành 60.000 ms ([App.jsx:44](../dashboard/FE/src/App.jsx#L44)). Thêm cache kết quả 60 giây trong BE.

**Chuyển sang Athena:**
- [x] Thay `clickhouse.py` bằng client Athena (`pyathena`, workgroup `fraud-detection`). Tham số dạng `{name:Type}` đổi sang `?`.
  > `BE/athena.py`. Giá trị người dùng nhập (`tx_id`, `decision`, account id) đi qua `?` (execution parameters); mốc thời gian do server tính được ghi thẳng thành literal `TIMESTAMP '…'`. Kết quả trả về giữ đúng format cũ (`YYYY-MM-DD HH:MM:SS.ffffff` UTC) nên FE không phải đổi. Độ trễ hiển thị đổi sang `decided_at − coalesce(kafka_at, produced_at)`.
- [x] Đổi cú pháp: `countIf` → `count_if`, `sumIf` → `sum(...) FILTER (WHERE ...)`, `toFloat64`/`toString` → `CAST`, `empty` → `IS NULL OR = ''`, `multiIf` → `CASE`, `toStartOfInterval` → `from_unixtime(floor(to_unixtime(t)/n)*n)`, `uniqExact` → `count(DISTINCT)`.
  > Kiểm chứng: chạy toàn bộ endpoint qua FastAPI TestClient trên Trino local (Athena v3 dùng Trino) với bảng cùng kiểu cột, dữ liệu sinh từ generator (7.279 giao dịch, 2 ngày mô phỏng): mọi truy vấn chạy và trả số liệu hợp lý. Chưa chạy trên Athena thật.
- [x] `WITH FILL` ([sql.py:14](../dashboard/BE/sql.py#L14)): sinh dãy mốc bằng `sequence()` + `UNNEST` rồi `LEFT JOIN`, hoặc điền chỗ trống trong Python.
  > Điền trong Python (`sql.fill_buckets`).
- [x] Tên bảng: `fraud_detection.X` → `fraud.X`.

**Đóng gói:**
- [x] Image arm64:
  - `dashboard-be` (FastAPI).
  - `dashboard-fe`: nginx phục vụ thư mục `dist/` và proxy `/api` sang BE, cổng 8080.
  > Đã build arm64 local và chạy thử cặp container: trang và deep link trả 200, `/api` được proxy sang BE.
- [ ] Push cả hai lên ECR.
  > **Chưa push** (chờ bạn duyệt): `AWS_PROFILE=fraud-detection infra/scripts/build-images.sh --push dashboard-be dashboard-fe`.

## 9. Docker compose cho AWS
- [x] Tạo compose riêng cho stack-node, chạy với `--env-file /etc/fraud/instance.env`. Image tự build lấy từ ECR.
  > `real-time/infra/aws/docker-compose.yml`, image `${ECR_REGISTRY}/fraud-detection/<repo>:${IMAGE_TAG:-latest}`. Biến trong `instance.env` được truyền tường minh vào container cần dùng (`--env-file` chỉ dùng để thay biến trong file compose). UI chỉ mở trên `127.0.0.1` (qua `tunnel.sh`); chỉ Kafka `9094` mở ra ngoài.
- [x] **Giữ:** kafka, jobmanager, taskmanager, redis, redis-init, dlq-tool, prometheus, grafana, kafka-exporter, cadvisor, dashboard-be, dashboard-fe.
- [x] **Bỏ:** minio, minio-init, clickhouse. RedisInsight tuỳ bạn.
  > Giữ RedisInsight (`tunnel.sh redisinsight` đã có sẵn). Bỏ job `clickhouse` khỏi `prometheus.yml`.
- [ ] **Đưa compose và cấu hình lên máy:** gom vào một thư mục (ví dụ `real-time/infra/aws/`), gồm `docker-compose.yml` + các file cấu hình nó mount (prometheus, grafana, create-topics.sh…), và tuỳ chọn `start.sh` nếu cần thêm bước sau `compose up` (ví dụ upload jar Flink). Rồi chạy `infra/scripts/deploy.sh stack real-time/infra/aws`. Mỗi lần `up.sh stack`, máy tự tải thư mục này về `/opt/fraud` và khởi động. Sửa cấu hình khi máy đang chạy: `deploy.sh stack <dir> --apply`.
  > Thư mục đã đủ: `docker-compose.yml`, `start.sh` (lấy mật khẩu Grafana từ SSM rồi `compose up`), và symlink tới `kafka/`, `redis/`, `prometheus/`, `grafana/`, `schemas/` (`aws s3 sync` đi theo symlink, không phải chép file). Đã chạy thử cả stack local bằng bản copy đã resolve symlink: mọi service lên, TaskManager 6 slot, jar được upload, Prometheus scrape được Flink/Kafka; `redis-init` chỉ lỗi vì laptop không có credentials.
  > **Chưa chạy `deploy.sh`** (upload lên S3, chờ bạn duyệt): `AWS_PROFILE=fraud-detection infra/scripts/deploy.sh stack real-time/infra/aws`.

## 10. Chạy thử và benchmark
- [ ] `infra/scripts/up.sh stack --hours 2` (Spot).
- [ ] Trên máy: `docker compose up -d`, upload jar Flink. Trên laptop: `tunnel.sh flink`, chạy generator (`fresh_run` sẽ submit job).
- [ ] **Chạy thử thang tải 1 giờ.** Kiểm tra:
  - CPU stack-node dưới 85%.
  - p99 của `decided_at − kafka_at`.
  - Consumer lag không tăng liên tục.
  - Athena đếm được số dòng ở cả 4 bảng.
  - Dashboard và Grafana hiển thị đúng.
- [ ] `infra/scripts/down.sh`.
- [ ] **Benchmark 24 giờ:** `up.sh stack --hours 26 --on-demand`.

## 11. Dọn dẹp repo
- [ ] Bỏ `real-time/infra/clickhouse/`, MinIO trong compose, các lệnh truncate ClickHouse trong `scripts/stop-all.sh` và `infra/reset.sh`, `make redis-load` (nếu đã đổi cách nạp).
- [ ] `benchmarks/metrics_collector.py` chuyển sang Athena.
- [ ] Cập nhật README và `docs/architecture/*` của `real-time/` và `dashboard/`, cùng `aws_services.docx` (đang ghi ClickHouse).
