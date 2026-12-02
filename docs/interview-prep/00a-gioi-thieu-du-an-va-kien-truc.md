# CHỦ ĐỀ 0 — Giới thiệu dự án: Mochi Data Platform

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · File **mở đầu**, đọc trước file 01–06.
> **Cách dùng:** `[1]` là bản đồ tổng — đọc khi cần trả lời "dự án làm gì, data từ đâu, kiến trúc ra sao". `[2]` có sẵn 3 bản kể (60 giây / 3 phút / 10 phút) để học thuộc. `[3]` gồm 3 câu đào sâu **và** 12 câu general hay gặp. `[4]` là sự cố **mở màn** — cái đặt nền cho cả 6 chủ đề sau.

---

## [0] TỪ ĐIỂN NHANH — Service nào làm gì trong dự án NÀY

> Không phải định nghĩa sách giáo khoa. Cột "trong Mochi" là việc thật tôi giao cho nó. Cột "owner" dùng để nói thật khi phỏng vấn.

| Service / Object | Là gì (1 dòng) | Trong Mochi nó làm gì | Owner |
|---|---|---|---|
| **RDS Postgres** (nguồn) | DB vận hành của hệ POS và CRM | Nguồn sự thật nghiệp vụ: 34 bảng ở 3 schema `sales` (22) + `crm` (8) + `catalog` (4) — `catalog` nhỏ nhưng tách replication task riêng | Team Backend |
| **AWS DMS** | Replicate DB → S3 theo `full-load-and-cdc` | 3 replication task (sales, crm, catalog), CDC liên tục, không chờ export đêm | Tôi |
| **Amazon S3** | Object storage | Raw zone + **replay buffer** + nơi chứa Glue script, dbt artifact, Terraform state | Tôi (bucket `mochi-raw`), Anand (state) |
| **AWS Glue (Spark)** | Job Spark managed, bill theo DPU-giờ | Convert CSV thô DMS ghi ra → Parquet, partition `dt=/hour=`; **Glue bookmark theo dõi file/partition đã đọc để incremental read** (không đọc lại file cũ). Dedupe bản ghi làm ở tầng SQL (`QUALIFY row_number()` / `MERGE`), **không** làm ở Glue | Tôi |
| **Kinesis Data Streams** | Hàng đợi streaming chia shard | 5 luồng event nghiệp vụ, 12 → 24 shard, ~5.000 events/giây | Tôi + Ken |
| **Kinesis Firehose** | Micro-batch writer Kinesis → S3 | Micro-batch writer Kinesis → S3; **Lambda transform chỉ parse/enrich/lọc nhẹ** (dưới giới hạn payload mỗi batch Lambda); **Parquet nhờ native format conversion của Firehose** (dùng Glue Data Catalog schema) + **dynamic partitioning** theo `dt=/hour=` | Ken |
| **AWS Lambda** | Function không server | (a) transform trong Firehose, (b) consumer EFO cho cảnh báo realtime | Ken |
| **Snowpipe** | Load liên tục file mới từ stage | `AUTO_INGEST` qua SQS; **~600 file/ngày (trước tối ưu 1.440)** `[CẦN TÁC GIẢ XÁC NHẬN]` — xem ghi chú ở [1.7]: số này không khớp 5.000 evt/s × 1 KB | Tôi |
| **Snowflake RAW** | Database tầng landing | 1:1 với nguồn, có `_loaded_at`/`_ingest_ts`/`_seq`, **không** business logic | Tôi |
| **Snowflake CURATED** | Database tầng đã làm sạch | 14 bảng CDC merge bằng Stream + Task; trong đó **8 bảng dimension chạy `dbt snapshot` để SCD2** | Tôi + Ken |
| **Snowflake ANALYTICS** | Database tầng mart | 140 model dbt: `stg_` → `int_` → `fct_`/`dim_`/`mart_` | Tôi + Priya (semantics) |
| **Snowflake OPS** | Database vận hành | `cost_daily`, `alert_queue`, `pii_columns`, `dbt_artifacts_manifest` | Tôi |
| **Stream + Task** | CDC **trong** warehouse (offset + SQL theo lịch/`WHEN`) | 1 root task + 12 child task cho 14 bảng CDC; `SYSTEM$STREAM_HAS_DATA` làm guard | Tôi |
| **Dynamic Table** | Bảng tự refresh, khai báo bằng SELECT | 6 model mart declarative (aggregate đơn giản, không cần history) | Ken |
| **dbt Core** | SQL + Jinja + test + docs, chạy trên warehouse | 140 model, 380 test, **38 snapshot** (= 8 bảng SCD2 lõi trên CURATED với `strategy: check` + 30 snapshot `strategy: timestamp`), slim CI 6 phút | Tôi (mentor Ken) |
| **MWAA Airflow 2.7** | Managed Airflow | 1 DAG/ngày `mochi_batch_daily` 01:00, own **giờ chạy** của batch | Tôi |
| **Terraform** | Infrastructure-as-Code | ~180 resource, 2 môi trường, S3 state + DynamoDB lock | Tôi (module lõi), Ken (streaming) |
| **Alation** | Data catalog thương mại | Glossary, stewardship, lineage synthetic từ dbt; OCF connector | Anand (connector/license), tôi (metadata dbt) |
| **GitHub Actions** | CI/CD | Slim CI dbt, `terraform plan` → review → apply artifact, post-apply assert | Tôi |
| **DynamoDB** | Key-value, độ trễ 1 chữ số ms | **Không phải nguồn phân tích**: bảng lease của KCL + `mochi-tf-lock` | Ken (lease), Anand (lock) |

**3 thứ KHÔNG có trong dự án này** (nói ra để không bị bắt bẻ): không có Kafka (dùng Kinesis), không có Spark ngoài Glue (không có EMR/Databricks), không có dbt Cloud (dùng dbt Core + GitHub Actions).

---

## [1] CƠ CHẾ THẬT

### 1.1 Doanh nghiệp làm gì, và dữ liệu phải trả lời 3 câu hỏi nào

Mochi là chuỗi bán lẻ F&B ~**900 cửa hàng**, có POS tại quầy + đặt online. Dữ liệu không phục vụ "big data" — nó phục vụ **3 câu hỏi cụ thể của 3 team**, và mỗi câu có SLA khác nhau. Đây là thứ tôi luôn nói **trước** khi vẽ kiến trúc, vì nó quyết định mọi lựa chọn phía sau:

| Ai hỏi | Câu hỏi | Grain | SLA | Hậu quả nếu trễ/sai |
|---|---|---|---|---|
| **Finance** | "Doanh thu thuần hôm qua bao nhiêu, đã trừ refund chưa?" | `(order_date, channel)` | có số trước **07:00 ICT** | close ngày bị đẩy, 40 người chờ |
| **Ops** | "Cửa hàng X hôm nay bán gì, còn tồn bao nhiêu?" | `(store_id, hour, product_id)` | freshness **< 5 phút** | hết hàng mà không biết, điều phối sai |
| **Risk / Legal** | "Cột `net_revenue` này từ đâu, có PII không, cơ sở GDPR là gì?" | cột | trả lời được **trong 5 phút** | audit GDPR trễ, phạt |

> Bổ sung cho dòng Ops: **p99 ~ 6–7 phút** — chấp nhận vì Ops không query p99 (họ query "cửa hàng X hôm nay bán gì", không phải "mọi sự kiện phải có sau 5 phút"); nếu cần p99 < 5' thì phải bỏ chặng S3, dùng Snowpipe Streaming — cái giá là mất replay buffer, xem [1.4] và chủ đề 3.

Ba câu này giải thích toàn bộ kiến trúc: **Finance** cần batch đúng và xong sớm → DMS + Glue + Snowpipe + dbt incremental. **Ops** cần độ mới → Kinesis + Firehose + Snowpipe (p95 4 phút, không phải "real-time" như slide hay nói). **Risk** cần lineage + tag PII → dbt `meta` + Alation. Một kiến trúc "real-time tất cả" sẽ đắt gấp 3 lần mà Finance vẫn chỉ đọc số 1 lần/ngày.

### 1.2 Bốn câu hỏi phải có câu trả lời trước khi vẽ bất kỳ kiến trúc nào

| Câu hỏi | Câu trả lời của Mochi | Nếu câu trả lời khác thì kiến trúc đổi thế nào |
|---|---|---|
| **SLA thật là bao nhiêu?** | Batch 07:00; streaming p95 < 5 phút | < 30 giây thì bỏ chặng S3, dùng Snowpipe Streaming / direct write |
| **Volume & shape?** | 2 TB/ngày batch, 5.000 events/s (1 KB/event), 41 triệu dòng event/ngày | 20 TB/ngày thì Snowpipe per-file không còn rẻ, phải gom file lớn hơn hoặc `COPY` theo batch |
| **Ai được ghi vào đâu?** | Chỉ ingestion ghi RAW; chỉ Stream/Task + dbt ghi CURATED; chỉ dbt ghi ANALYTICS | Nếu analyst được ghi mart thì mọi lineage thành vô nghĩa |
| **Ai own chi phí?** | Tôi own cost Snowflake, Anand own account-level monitor (cần `ACCOUNTADMIN`) | Không ai own = mặc định tăng 40%/năm (đúng cái đã xảy ra) |

Câu này tôi học từ Anand: *"Đừng vẽ trước khi biết SLA. Kiến trúc cho 30 giây và kiến trúc cho 5 phút khác nhau ở 3 chặng, không phải ở 1 tham số."*

### 1.3 Nguồn dữ liệu: 50 bảng = 3 nhóm + 1 nhóm "long tail"

| # | Nhóm nguồn | Số bảng | Đường vào warehouse | Latency | Ví dụ bảng |
|---|---|---|---|---|---|
| 1 | **Giao dịch** — RDS Postgres schema `sales` | 22 | DMS `full-load-and-cdc` → S3 `batch/` → Glue → S3 Parquet → Snowpipe | 25–40 phút | `orders`, `order_lines`, `payments`, `refunds`, `shifts`, `cash_drawer` |
| 2 | **Master data** — RDS schema `crm` (8 bảng) + `catalog` (4 bảng) | 12 | cùng đường DMS (3 replication task riêng để retry độc lập) | 25–40 phút | `customers`, `stores`, `products`, `price_list`, `promotions` |
| 3 | **Event** — POS service + app/clickstream | 5 topic (10 luồng) | Kinesis (12→24 shard) → Firehose (Lambda transform) → S3 `events/` → Snowpipe | p50 **2'20**, p95 **4'** | `pos_events`, `cart_events`, `payment_auth`, `app_clickstream` |
| 4 | **File đối tác** (long tail) | 6 | SFTP → S3 `partner/` → Snowpipe | theo lịch đối tác (ngày/tuần) | `settlement`, `loyalty_points`, `supplier_invoice` |
| | **Tổng** | **50** | | | |

Ba điều cần nói rõ khi bị hỏi "50 bảng là gì":

- **50 bảng là *bảng nguồn*, không phải 50 pipeline.** Chỉ có **3 DMS task**, **5 delivery stream**, **2 Snowpipe** (1 cho batch, 1 cho event) — số pipeline nhỏ hơn số bảng rất nhiều, vì tôi cố tình gom để mỗi lần warehouse resume xử lý nhiều bảng.
- **10 luồng event = 5 topic × 2 lane** (lane alert và lane archive); về mặt **bảng nguồn** thì đó chỉ là **1 bảng `RAW.EVENTS`** (archive) + **1 bảng `RAW.EVENTS_ALERT`** (alert) — chi tiết ở chủ đề 3. Đừng nhân 10 lên thành 10 pipeline.
- **50 là số *bảng nguồn logic*, không phải số bảng vật lý ở RAW.** Vì 10 luồng event hạ cánh vào 2 bảng, RAW có 34 (DMS) + 6 (file đối tác) + 2 (event) = **42 bảng**. Bị hỏi "RAW 50 bảng à?" thì trả lời đúng: **nguồn 50, RAW 42** — người hỏi câu này đã từng đếm.
- **DynamoDB không phải nguồn phân tích.** Nó xuất hiện 2 chỗ: lease table của KCL và Terraform state lock. Nếu bị hỏi "sao không CDC DynamoDB", tôi nói thật: *"chưa làm — muốn thì dùng DynamoDB Streams + Lambda, nhưng chưa có yêu cầu phân tích nào cần."*

**Câu chốt cho câu hỏi "vậy data vào warehouse lúc nào?"** — đây là chỗ nhiều người kể sai nhất:

> "DMS CDC + Glue bookmark chạy liên tục trong ngày (latency 25–40 phút); MWAA DAG `01:00` là lần chốt sổ batch cuối ngày để Finance có số trước SLA 07:00, không phải lần duy nhất dữ liệu vào warehouse."

### 1.4 Kiến trúc: 2 mặt phẳng + 1 control plane

```mermaid
flowchart TB
  subgraph SRC["Nguồn dữ liệu"]
    PG_SALES["RDS Postgres · schema sales · 22 bảng"]
    PG_MASTER["RDS Postgres · crm 8 + catalog 4 · 12 bảng"]
    EVT_SRC["POS service + App/clickstream · 5.000 evt/s"]
    SFTP_SRC["Đối tác SFTP · 6 file"]
  end

  subgraph ING["Mặt phẳng Ingestion · chỉ đưa dữ liệu vào, không đổi nghĩa nghiệp vụ"]
    DMS["AWS DMS · full-load-and-cdc · 3 replication task"]
    S3_BATCH["S3 mochi-raw/batch/dt=/hour= · replay buffer 1"]
    GLUE["Glue Spark · chỉ đọc file mới theo bookmark"]
    S3_PQ["S3 mochi-raw/batch_parquet/dt=/hour= · replay buffer 2"]
    PIPE_BATCH["Snowpipe batch · AUTO_INGEST qua SQS"]
    KDS["Kinesis Data Streams · 12 → 24 shard"]
    EFO_LAMBDA["EFO + Lambda · cảnh báo realtime ~70 ms · không qua Snowflake"]
    FIREHOSE["Firehose · Lambda transform nhẹ + Native Parquet Conversion + Dynamic Partitioning"]
    S3_EVENTS["S3 mochi-raw/events/dt=/hour= · replay buffer 3"]
    PIPE_EVENT["Snowpipe event · AUTO_INGEST qua SQS"]
    S3_PARTNER["S3 mochi-raw/partner/"]
  end

  subgraph SFL["Các tầng dữ liệu Snowflake"]
    RAW["RAW · 1:1 với nguồn · _loaded_at / _ingest_ts / _seq"]
    CUR["CURATED · Stream + Task MERGE 14 bảng · dbt snapshot 8 SCD2"]
    ANA["ANALYTICS · stg_ → int_ → fct_ / dim_ / mart_ · 6 Dynamic Table"]
    OPS_DB["OPS · cost_daily / alert_queue / pii_columns / dbt_artifacts_manifest"]
  end

  subgraph CTL["Control Plane và Observability"]
    MWAA["MWAA Airflow · DAG mochi_batch_daily 01:00"]
    TASK_DT["Snowflake Task + Dynamic Table · event-driven"]
    TF["Terraform · 180 resource"]
    GHA["GitHub Actions · slim CI dbt + terraform plan/apply"]
    ALATION["Alation · glossary / lineage / PII tag"]
    BI["BI · Metabase / Superset"]
    OBS["ops.cost_daily · TASK_HISTORY · dbt source freshness"]
  end

  PG_SALES --> DMS
  PG_MASTER --> DMS
  DMS -->|CDC flush theo batch nhỏ| S3_BATCH
  S3_BATCH --> GLUE
  GLUE -->|incremental, bookmark| S3_PQ
  S3_PQ --> PIPE_BATCH
  EVT_SRC -->|put_records, key = order_id| KDS
  KDS --> EFO_LAMBDA
  KDS --> FIREHOSE
  FIREHOSE --> S3_EVENTS
  S3_EVENTS --> PIPE_EVENT
  SFTP_SRC --> S3_PARTNER
  S3_PARTNER -->|dùng chung pipe batch, stage riêng| PIPE_BATCH
  PIPE_BATCH --> RAW
  PIPE_EVENT --> RAW
  RAW -->|Stream + Task MERGE| CUR
  CUR -->|dbt 140 model / 380 test| ANA
  ANA --> BI
  ANA --> ALATION
  TASK_DT -->|event-driven| CUR
  MWAA -.->|chốt sổ 01:00| GLUE
  MWAA -.->|chốt sổ 01:00| ANA
  TF -.-> RAW
  GHA -.-> TF
  OPS_DB -.-> OBS

  classDef source   fill:#fef3c7,stroke:#f59e0b,color:#78350f
  classDef batch    fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a
  classDef stream   fill:#dcfce7,stroke:#22c55e,color:#14532d
  classDef store    fill:#ede9fe,stroke:#8b5cf6,color:#4c1d95
  classDef control  fill:#f3f4f6,stroke:#6b7280,color:#1f2937

  class PG_SALES,PG_MASTER,EVT_SRC,SFTP_SRC source
  class SRC source
  class DMS,S3_BATCH,GLUE,S3_PQ,PIPE_BATCH,S3_PARTNER batch
  class KDS,EFO_LAMBDA,FIREHOSE,S3_EVENTS,PIPE_EVENT stream
  class RAW,CUR,ANA,OPS_DB store
  class MWAA,TASK_DT,TF,GHA,ALATION,BI,OBS control
  class CTL control

  style SRC fill:#fffbeb,stroke:#f59e0b,stroke-width:2px
  style ING fill:#f8fafc,stroke:#94a3b8,stroke-width:2px
  style SFL fill:#faf5ff,stroke:#8b5cf6,stroke-width:2px
  style CTL fill:#f9fafb,stroke:#6b7280,stroke-width:2px
```

<!-- ASCII fallback: giữ nguyên sơ đồ gốc cho viewer không render Mermaid
NGUỒN                              MẶT PHẲNG INGESTION (không transform nghiệp vụ)
──────────────────────────────────────────────────────────────────────────────────
RDS Postgres sales(22) + crm(8) + catalog(4)
   │  DMS full-load-and-cdc
   ▼
S3  mochi-raw/batch/dt=/hour=/                ← replay buffer #1
   │  Glue PySpark (bookmark, G.2X × 10)
   ▼
S3  mochi-raw/batch_parquet/dt=/hour=/        ← replay buffer #2
   │  Snowpipe AUTO_INGEST (SQS do Snowflake tạo)
   │
POS service / app  (5.000 evt/s)              │
   │  put_records  (partition key = order_id) │
   ▼                                          │
Kinesis (12 → 24 shard)                       │
   ├── EFO ──► Lambda ──► cảnh báo realtime (~70 ms)   [không qua Snowflake]
   ▼                                          │
Firehose (Lambda transform nhẹ + native Parquet conversion + dynamic partition)   │
   ▼                                          │
S3  mochi-raw/events/dt=/hour=/               │  ← replay buffer #3
   │                                          │
Đối tác SFTP ─► S3 partner/ ──────────────────┤
                                              ▼
                   ┌────────────────────────────────────────┐
                   │ SNOWFLAKE RAW — 1:1 với nguồn          │  _loaded_at/_ingest_ts/_seq
                   └──────────────────┬─────────────────────┘
                                      │  MẶT PHẲNG TRANSFORM
                   ┌──────────────────▼─────────────────────┐
                   │ CURATED: Stream + Task (MERGE 14 bảng) │  dedupe, soft delete
                   │          dbt snapshot (8 SCD2 lõi + 30 timestamp)   │
                   └──────────────────┬─────────────────────┘
                                      │  dbt 140 model / 380 test (incremental)
                   ┌──────────────────▼─────────────────────┐
                   │ ANALYTICS: stg_ → int_ → fct_/dim_/mart│  + 6 Dynamic Table
                   └──────────────────┬─────────────────────┘
                                      │
        BI (Metabase/Superset) · Alation (catalog) · Finance / Ops / Risk
-->

**Đọc sơ đồ này đúng 3 điều** — cũng là 3 câu bị hỏi nhiều nhất khi nhìn sơ đồ:

1. **Đường batch DMS → Glue → Snowpipe KHÔNG chờ DAG.** DMS CDC ghi file lên S3 liên tục theo batch nhỏ; Glue chạy incremental (bookmark chỉ đọc file/partition mới) → nhóm giao dịch + master data đạt latency **25–40 phút trong ngày**, không phải 1 lần/ngày. MWAA DAG `mochi_batch_daily` (01:00) chỉ là **lần chốt sổ cuối ngày** để Finance có số trước SLA 07:00.
2. **Đường Kinesis → Firehose → Snowpipe là near real-time / micro-batch**, không phải "real-time": p50 **2'20**, p95 **4'** (p99 ~6–7 phút). "Real-time" thật (~70 ms) chỉ có ở lane Lambda/EFO và **không đi qua Snowflake**.
3. **Snowflake Task chạy event-driven** (`WHEN SYSTEM$STREAM_HAS_DATA`), **không** đặt `schedule` trùng giờ batch — nếu cả hai cùng time-driven thì mỗi đêm có 2 thứ đánh nhau và không ai biết cái nào chạy trước.

**Control plane** (không nằm trong luồng dữ liệu): MWAA giữ *giờ chạy* batch — mũi tên nét đứt "chốt sổ 01:00" chỉ vào Glue và dbt · Snowflake Task chạy *event-driven* — mũi tên vào CURATED · Terraform tạo hạ tầng · GitHub Actions chạy CI/CD.
**Observability**: `ops.cost_daily` · `ops.alert_queue` · `TASK_HISTORY` · `dbt source freshness` · `run_results.json` · Alation trust score.

**Vì sao có chặng S3 ở giữa — câu bị hỏi nhiều nhất khi nhìn sơ đồ này.** Ba lý do, mỗi lý do có giá của nó:

1. **Replay buffer.** S3 giữ file gốc (`purge = false`). Sự cố hot shard mất 842.000 event được cứu một phần nhờ file Parquet còn trên S3.
2. **Tách lỗi.** Glue chết 2 giờ không làm đứt đường vào warehouse; Snowpipe load lại đúng file đã có. DMS ghi trực tiếp vào Snowflake thì một lỗi schema ở nguồn sẽ chặn cả đường.
3. **Chi phí.** S3 ~$0,023/GB-tháng; Snowflake storage ~$23/TB-tháng **cộng Time Travel**. Giữ 3 ngày file gốc trên S3 rẻ hơn giữ 3 ngày Time Travel trong Snowflake.

Giá phải trả: **+~80 giây latency** và **thêm 2 chỗ để debug lúc 2 giờ sáng**. Nếu SLA là 30 giây tôi bỏ chặng này ngay — xem chủ đề 3.

### 1.5 Phân tầng: ai được ghi vào đâu (luật cứng, không thương lượng)

| Tầng | Database | Ai ghi | Nội dung | Time Travel | Warehouse |
|---|---|---|---|---|---|
| **Landing** | `RAW` | Snowpipe / COPY INTO replay | 1:1 với nguồn + `_loaded_at`, `_ingest_ts`, `_seq`. **Không** join, **không** business rule | 3 ngày; bảng lớn đặt `MAX_DATA_EXTENSION = 7` | Snowpipe serverless |
| **Curated** | `CURATED` | Stream + Task (14 bảng CDC), dbt snapshot (8 bảng SCD2 + 30 snapshot `timestamp`) | Dedupe, typing, soft delete, SCD2 | 7 ngày | `TRANSFORM_XS` (task), `TRANSFORM_M` (snapshot) |
| **Analytics** | `ANALYTICS` | dbt (`DBT_PROD`) | `stg_` (1:1 raw, chỉ rename/cast) → `int_` (join trung gian) → `fct_`/`dim_` (grain rõ) → `mart_` (đúng nhu cầu BI) | 1 ngày | `TRANSFORM_M`, DT dùng `TRANSFORM_M` |
| **Ops** | `OPS` | Task monitor, CI script | `cost_daily`, `alert_queue`, `pii_columns`, `dbt_artifacts_manifest` | 7 ngày | `OPS_XS` |

Ba luật tôi bảo vệ bằng review, không bằng lời nói:

1. **RAW không bao giờ bị `update` tại chỗ.** Sai thì replay từ S3 hoặc `truncate partition + reload`. Nếu ai `update` RAW, khả năng replay mất — và đó là toàn bộ giá trị của chặng S3.
2. **Mỗi bảng ANALYTICS có đúng 1 grain, ghi trong `description`.** `fct_order_lines` là "1 dòng = 1 order line **sau dedupe**", không phải "1 dòng = 1 dòng nguồn".
3. **Không bảng nào ở ANALYTICS đọc trực tiếp RAW.** Bắt buộc qua `stg_` — vì `stg_` là chỗ duy nhất khai báo `_loaded_at` và test freshness.

Quy ước tên: `stg_<nguồn>__<bảng>` · `int_<mục đích>` · `fct_<sự kiện>` · `dim_<thực thể>` · `mart_<domain>_<grain>` (ví dụ `mart_finance_revenue_daily`).

### 1.6 Ai own "giờ": MWAA, Snowflake Task, Dynamic Table, monitor

| Việc | Chạy bằng | Vì sao | Chi phí/tháng |
|---|---|---|---|
| Batch xuyên hệ thống (DMS → Glue → dbt → publish) | **MWAA** DAG `mochi_batch_daily`, `0 1 * * *`, `max_active_runs=1` | Task Snowflake **không gọi được** API AWS | ~$410 (`mw1.small` + 2–6 worker) |
| CDC trong warehouse (stream → MERGE) | **Snowflake Task**, `WHEN SYSTEM$STREAM_HAS_DATA(...)` | latency giây, không có tầng trung gian để fail | ~$650 |
| 6 model mart aggregate | **Dynamic Table**, `TARGET_LAG = 10 minutes` | declarative, ít code, không cần history | nằm trong `TRANSFORM_M` |
| Monitor cost / task state | Task riêng 15 phút (`ops.t_monitor_*`) | phải chạy cả khi batch không chạy | `OPS_XS` ~$30 |

**Quy tắc chống "2 nguồn sự thật về thời gian":** MWAA own giờ chạy batch. Snowflake Task **không được** đặt `schedule` trùng giờ batch, chỉ chạy theo `WHEN`. Nếu cả hai cùng time-driven, mỗi đêm có 2 thứ đánh nhau và không ai biết cái nào chạy trước. Đây là quy tắc tôi phải viết vào design doc vì đã từng vi phạm.

### 1.7 Con số phải thuộc (scale sheet)

| Hạng mục | Trước tối ưu | Sau tối ưu | Ghi chú |
|---|---|---|---|
| Thời gian batch | **4 giờ** (04:30 → 08:30) | **25 phút** (01:00 → 01:25) | trễ SLA 90 phút/ngày → margin 5,5 giờ |
| Snowflake cost | $15k/tháng | **$9,75k/tháng** (−35%) | 5.000 → 2.620 credit + serverless |
| Warehouse | `DEV_XS`, `BATCH_M`, `TRANSFORM_L` | `DEV_XS`, `BATCH_M`, `TRANSFORM_M`, `ADHOC_S`, `OPS_XS` | L→M, tách ad-hoc |
| Snowpipe file/ngày | 1.440 | 600 `[CẦN TÁC GIẢ XÁC NHẬN]` | buffer 5 MB → 128 MB — số này **không khớp** 5.000 evt/s × 1 KB, xem ghi chú dưới bảng |
| Kinesis | 12 shard, không EFO | 24 shard + EFO cho Lambda | +$131/tháng |
| Freshness event | p50 2'20 · p95 4' | không đổi (đúng SLA) | "real-time" là 70 ms ở lane Lambda |
| dbt | 140 model / 380 test / CI 38 phút | 140 / 380 / CI **6 phút** | `state:modified+` + `--defer` |
| Terraform | 180 resource, 0 lock | 180 resource, S3 + DynamoDB lock | post-apply assert |
| Storage | ~55 TB | ~50 TB | Time Travel 3 ngày |

**Hai ghi chú về số trong bảng này — nói trước để không bị bắt bẻ:**

1. **`$9,75k` là Snowflake credit**, không phải tổng data platform. Tổng platform ~**$10,8k/tháng**: Snowflake **$9,75k** + MWAA ~$410 + Glue ~$238 + DMS ~$120 + Kinesis ~$131 (24 shard + EFO) + S3 ~$140 (khoảng 6 TB = 3 ngày × 2 TB/ngày, ~$0,023/GB-tháng — riêng S3 là số tôi **tự tính**, `[CẦN TÁC GIẢ XÁC NHẬN]`). Nếu ai hỏi "cost của platform" mà tôi trả lời $9,75k thì tôi đang nói thiếu 4 tờ hoá đơn AWS.
2. **Snowpipe file/ngày — `[CẦN TÁC GIẢ XÁC NHẬN]`.** 600 (sau) / 1.440 (trước) khớp cách tính ở chủ đề 3 (buffer 60 s/5 MB → ~60 file/giờ → 1.440 file/ngày; tăng buffer 128 MB → ~25 file/giờ → 600). Nhưng nếu lấy 5.000 evt/s × 1 KB = 5 MB/s thì 1.440 file/ngày chỉ tương đương ~300 KB/file — nghĩa là không phải toàn bộ 5 MB/s đi qua lane đó. Tính lại theo 3 lane: lane archive 128 MB/file ⇒ **~1.000 file/ngày**; lane alert (buffer 60 s hoặc 5 MB + dynamic partitioning) ⇒ **~500–1.500**; batch 34 bảng qua Glue ⇒ **~200–400** ⇒ **tổng hợp lý ~2.000–3.000 file/ngày**. Tôi **không tự đổi số** vì số thật phải đọc từ `pipe_usage_history` của dự án — cần tác giả xác nhận.

### 1.8 Vòng đời MỘT bản ghi — thứ chứng minh bạn thật sự làm, không phải học thuộc sơ đồ

**Batch (một `order_line` cuối ngày 30/04):**

| Giờ | Chặng | Ghi chú |
|---|---|---|
| 23:58 | POS ghi `order_lines` vào Postgres `sales` | business timestamp = 30/04 23:58 |
| 23:59 | DMS CDC đọc WAL, ghi file lên `s3://mochi-raw/batch/dt=2024-04-30/hour=23/` | DMS flush theo batch, không realtime |
| 01:00 | MWAA DAG start | **giờ do MWAA own**, không phải DMS |
| 01:01 | Kiểm tra watermark: DMS đã tới 23:59 chưa (`dms_task_is_done`) | nếu chưa → sensor chờ, `mode="reschedule"` |
| 01:06 | Glue đọc **chỉ file mới** (bookmark) → Parquet partition | 38 file, không đọc lại 3 ngày |
| 01:09 | Snowpipe load → `RAW.ORDER_LINES` (`_loaded_at` = lúc này) | SQS notification |
| 01:13 | Root task MERGE 14 bảng từ stream → `CURATED` | dedupe `row_number()`, soft delete |
| 01:23 | dbt build `tag:daily`: `stg_` → `int_` → `mart_finance_revenue_daily` + test | incremental, lookback 3 ngày |
| 01:25 | Publish + `dbt source freshness` assert | **Finance có số, SLA 07:00** |

Con số 25 phút là **median**. Nếu bị hỏi "nếu DMS trễ thì sao": sensor dùng `mode='reschedule'` (nhả worker, không chiếm slot suốt 30 phút), `poke_interval=60s`, `timeout=1800s` (30 phút) — nếu watermark DMS chưa tới sau 30 phút thì **task fail**, DAG có `retries=2` và `retry_delay=5 phút`. Finance nhận alert "số chưa sẵn sàng" thay vì nhận số sai — đây là quyết định thiết kế, không phải may mắn. (SLA nào cho phép chờ lâu hơn thì đổi `timeout=2700s` = 45 phút; tôi chọn 30 phút và giữ nhất quán ở mọi DAG.)

**Streaming (một event `order.paid`):**

| Giờ | Chặng | Ghi chú |
|---|---|---|
| 10:00:00,00 | POS service `put_records` (key = `order_id`) | ACK sau 0,03 s |
| 10:00:00,07 | Lambda consumer (EFO) nhận → bắn cảnh báo realtime | **~70 ms, không qua Snowflake** |
| 10:00:22 | Firehose buffer 60 s/5 MB đủ → Lambda transform → PUT S3 | lane alert giữ buffer nhỏ |
| 10:00:42 | S3 event → SQS → Snowpipe nhận thông báo | |
| 10:02:20 | File Parquet vào `RAW.EVENTS`, query được | **p50 2'20** |
| 10:04 | Mart trên `RAW.EVENTS` refresh (task 5 phút) | p95 trong SLA 5 phút |

Điểm ăn điểm khi kể: **hai lane, hai mục đích, hai chi phí.** Lane alert giữ buffer 60 s/5 MB để latency thấp; lane archive đẩy buffer lên 128 MB để giảm số file (và giảm tiền Snowpipe) chấp nhận file to hơn. Cùng một stream Kinesis, hai delivery stream. Số file/ngày tuyệt đối của 3 lane đang `[CẦN TÁC GIẢ XÁC NHẬN]` — xem ghi chú [1.7]; điều tôi **chắc** là chi phí Snowpipe tỉ lệ với **số lần load** (tối thiểu 60 s mỗi lần), không tỉ lệ với số byte, nên tăng buffer là cách giảm tiền rẻ nhất.

### 1.9 Ranh giới: tôi own gì, không own gì (nói trước để không bị bắt bẻ)

| Hạng mục | Owner | Phần tôi thật sự làm |
|---|---|---|
| Kiến trúc tổng thể, chọn công nghệ | **Anand** (Architect) | tôi viết design doc, làm spike 2 ngày, bảo vệ bằng số đo |
| Ingestion (DMS, Glue, Kinesis, Firehose, Snowpipe) | **Tôi** | toàn bộ, trừ Firehose/Lambda do Ken |
| CDC trong warehouse (stream/task) | Tôi + Ken | tôi viết procedure merge, Ken viết 5 task |
| dbt model, test, CI | **Tôi** | mentor Ken phần test; Priya own *nghĩa nghiệp vụ* của mart |
| Cost + monitoring | **Tôi** | `ops.cost_daily`, resource monitor cấp warehouse |
| Account-level resource monitor | Anand (`ACCOUNTADMIN`) | tôi đề xuất ngưỡng 75/90/100/110% |
| Terraform | Tôi | module lõi; Ken 2 module streaming |
| Alation OCF, license, Policy Center | Anand | tôi own metadata dbt, glossary, PII tag |
| SLA với business | sếp Hà | tôi cung cấp số + runbook |

### 1.10 Nếu được làm lại — 3 điều, mỗi điều 1 dòng

1. **Đặt `ops.cost_daily` trong tuần đầu, không phải tháng thứ 5** — hoá đơn có 3 tờ, và tờ serverless (clustering $3.594) không nằm trong dashboard nào tôi có.
2. **Post-apply assert cho Terraform ngay từ PR infra đầu tiên** — `show tasks` phải không có `suspended`; thiếu nó thì `apply` xanh vẫn là silent failure.
3. **Không bao giờ để test dbt ở `severity: warn`** — tôi đã trả $680k doanh thu ảo để học rằng warn không phải test, nó là ghi chú.

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

### 2.1 Bản 60 giây — dùng khi được hỏi "kể về dự án gần nhất"

"Mochi là chuỗi bán lẻ F&B khoảng 900 cửa hàng. Tôi làm Data Engineer **13 tháng** cho data platform: 50 bảng nguồn, 2 TB/ngày batch và 5.000 events/giây, đổ về Snowflake Enterprise, transform bằng dbt, orchestrate bằng MWAA, toàn bộ hạ tầng bằng Terraform.

Bài toán lúc tôi vào: batch chạy **4 giờ**, xong lúc 08:30 trong khi Finance cần số trước 07:00 — trễ SLA 90 phút mỗi ngày, và pipeline đang full-reload mỗi đêm.

Kiến trúc tôi làm có hai mặt phẳng: ingestion (DMS → S3 → Glue → Snowpipe cho batch, Kinesis → Firehose → Snowpipe cho event) và transform (Stream + Task cho 14 bảng CDC, dbt incremental cho 140 model). Sau 13 tháng, kết quả cuối: batch **4 giờ → 25 phút**, cost Snowflake **$15k → $9,75k/tháng**, **0 sự cố P1** (mất data hoặc sai số Finance) trong 6 tháng cuối.

Phần tôi tự hào nhất không phải con số — mà là **5 sự cố tôi đã gây ra** và cách tôi đóng lỗ hổng sau mỗi cái: duplicate `fct_order_lines` 2 ngày để lọt **$680k** doanh thu ảo vì test `severity: warn` (file 02) · hot shard Kinesis mất **842.000 event** (file 03) · cost spike $15k → $23k, trong đó **$3.594** là clustering ẩn (file 04) · Glue bookmark bị tắt trong Terraform, reprocess 3 ngày **$800** (file 05) · Alation lineage trắng 3 tháng, team Risk tự truy vết **36 giờ** (file 06). Cộng thêm sự cố thứ 6 — Task SUSPENDED 2 ngày không consume stream (file 01) — tôi đếm riêng vì nó là **silent failure**, không phải sai số. Tôi kể được cả cái sai, không chỉ cái đúng."

### 2.2 Bản 3 phút — dùng khi họ nói "vẽ kiến trúc cho tôi xem"

Bốn bước, đúng thứ tự này (đừng bắt đầu bằng sơ đồ):

1. **Bài toán (30 giây):** 3 team, 3 SLA khác nhau — Finance 07:00 (batch), Ops < 5 phút (freshness), Risk cần lineage cột (governance). Tôi nói rõ: *"SLA quyết định kiến trúc, nên tôi hỏi SLA trước khi vẽ."*
2. **Nguồn → RAW (45 giây):** 3 nhóm — 34 bảng Postgres qua DMS (full-load-and-cdc → S3 → Glue → Snowpipe), 10 luồng event qua Kinesis → Firehose → Snowpipe, 6 file đối tác. Điểm quan trọng: **S3 là replay buffer, không phải chỗ trung chuyển cho vui** — nó đã cứu tôi 842.000 event.
3. **RAW → mart (60 giây):** Stream + Task cho 14 bảng CDC (vì cần soft delete và SCD2, Dynamic Table không giữ history); dbt incremental 140 model với `unique_key` là surrogate key và lookback 3 ngày theo `_loaded_at`; 6 Dynamic Table cho mart aggregate.
4. **Vận hành (45 giây):** MWAA own giờ batch (01:00), Task event-driven; Terraform 180 resource; 4 lớp observability (freshness, volume anomaly, task state, cost); CI slim 6 phút. Kết quả: 25 phút, $9,75k, và 3 trade-off tôi phải nói rõ — latency 2'20 thay vì "real-time", mất ordering theo customer, và `ADHOC_S` chậm hơn cho analyst.

### 2.3 Bản 10 phút — outline khi họ nói "đi sâu"

| Phút | Nội dung | Dẫn tới file |
|---|---|---|
| 0–2 | Bài toán + 3 SLA + vì sao không "real-time tất cả" | file này [1.1] |
| 2–4 | Sơ đồ + vì sao có chặng S3 + 3 trade-off | file này [1.4] |
| 4–6 | CDC: stream offset, MERGE + QUALIFY, vì sao không Dynamic Table | [01](01-snowflake-streams-tasks-dynamic-tables.md) |
| 6–8 | dbt: incremental, `_loaded_at`, test `severity`, slim CI | [02](02-dbt-incremental-data-quality-cicd.md) |
| 8–9 | Streaming: shard, partition key, EFO, Snowpipe 60 giây/file | [03](03-kinesis-firehose-snowpipe.md) |
| 9–10 | Cost: 60-giây minimum, clustering ẩn, $8.634 đi đâu | [04](04-snowflake-cost-optimization.md) |

Nếu họ chỉ còn 10 phút, **đừng** kể IaC và Alation — hai phần đó hay bị coi là "phụ" cho tới khi họ hỏi. Khi họ hỏi, lúc đó mới nói: Terraform không quản lý state bên trong Snowflake, và lineage chỉ tốt bằng metadata bạn push.

---

## [3] 3 CÂU HỎI ĐÀO SÂU + 12 CÂU GENERAL NHANH

### 3.1 Q1: "Vẽ kiến trúc đi. Và tại sao mỗi mảnh lại ở đó, chứ không phải mảnh khác?"

Câu trả lời của tôi luôn bắt đầu bằng việc **từ chối vẽ ngay**: *"Cho em hỏi SLA và volume trước — 30 giây hay 5 phút, 200 GB hay 20 TB/ngày, vì câu trả lời đổi 3 chặng."* Sau đó vẽ 2 mặt phẳng:

- **Ingestion** — DMS → S3 → Glue → S3 → Snowpipe cho batch (34 bảng Postgres); Kinesis → Firehose → S3 → Snowpipe cho event (10 luồng). Hai đường khác nhau vì **đặc tính khác nhau**: batch là bảng có UPDATE/DELETE và cần snapshot nhất quán → DMS CDC + bookmark; event là append-only, cần throughput → Kinesis shard.
- **Transform** — Stream + Task cho 14 bảng CDC (**8 trong 14 là bảng dimension cần SCD2** — phần lớn cũng cần soft delete, stateful, tự quản offset; 8 bảng đó chạy `dbt snapshot` với `strategy: check` vì nguồn DMS có app-level backdate); dbt incremental cho 140 model (declarative, có test); Dynamic Table cho 6 mart aggregate (không cần history).
- **Bỏ chặng S3?** Không, vì 3 lý do ở [1.4]. Nhưng nếu SLA 30 giây thì tôi bỏ thật, dùng Snowpipe Streaming — và tôi đã đề xuất điều đó, Architect từ chối vì SLA thật là 5 phút.

Câu hỏi tiếp theo thường là *"sao không cho DMS ghi thẳng vào Snowflake?"* — DMS có target Snowflake, nhưng tôi không dùng vì: (a) mất replay buffer khi DMS sai mapping (đã xảy ra 1 lần với cột `numeric(12,4)` bị làm tròn, phải reload từ S3); (b) mọi thay đổi schema nguồn thành thay đổi trực tiếp trong warehouse, không có chỗ chặn; (c) chi phí load đắt hơn 3–4 lần so với Snowpipe theo file. Đổi lại tôi mất 25–40 phút latency — chấp nhận được vì Finance đọc 1 lần/ngày.

### 3.2 Q2: "Tại sao stack này? Sao không Redshift / Databricks / Fivetran?"

Tôi trả lời bằng **tiêu chí quyết định**, không bằng "vì công ty chọn":

| Tiêu chí | Mochi cần gì | Vì sao Snowflake thắng | Cái tôi phải trả |
|---|---|---|---|
| **Tách compute/storage** | 3 workload khác giờ (batch 01:00, ad-hoc 08:00–18:00, event cả ngày) | 1 bản dữ liệu, nhiều warehouse, hết giờ thì suspend | 60-giây minimum + bill theo uptime (chính là cú $23k) |
| **Semi-structured + SQL** | Event JSON từ POS + bảng quan hệ | `variant` + `flatten` không cần thêm engine | Dân SQL thuần phải học `lateral flatten` |
| **Governance sẵn** | Risk cần lineage cột + PII | `ACCESS_HISTORY`, `OBJECT_DEPENDENCIES`, tag, masking | Ít hơn Alation, nhưng 0 đồng |
| **Managed, không có platform team** | 3 DE + 1 Architect | Không phải vận hành cluster | Redshift RA3 tách được compute/storage nhưng kém linh hoạt khi 3 workload khác giờ; Redshift Spectrum phù hợp query S3 hơn là workload chính. Databricks mạnh hơn về Spark nhưng cần người own cluster |

Về ingestion tool: **Fivetran/Airbyte sẽ nhanh hơn DMS+Glue 6 tuần đầu**, nhưng với 50 bảng và 2 TB/ngày thì giá theo MAR (monthly active rows) vượt xa chi phí tự dựng ($238 Glue + ~$120 DMS/tháng). Tôi không phản đối Fivetran — tôi phản đối **trả giá theo dòng** khi dòng tăng 3× mỗi dịp lễ. Nếu công ty có 5 bảng và 3 người, tôi sẽ chọn Fivetran ngay.

Câu chốt ăn điểm: *"Không có stack đúng, chỉ có stack khớp với SLA, volume và số người vận hành. Đổi 1 trong 3 con số đó, câu trả lời của tôi đổi."*

### 3.3 Q3: "Làm sao anh biết hệ thống này đang ĐÚNG, chứ không chỉ đang CHẠY?"

"Chạy" là pipeline xanh. "Đúng" là 4 lớp tín hiệu, và mỗi lớp bắt được một loại lỗi khác nhau:

| Lớp | Công cụ | Bắt được lỗi gì | Ví dụ thật |
|---|---|---|---|
| **Freshness** | `dbt source freshness` (`warn_after 2h`, `error_after 6h`) | pipeline im lặng, không ghi gì | phát hiện hot shard 09:12 |
| **Volume anomaly** | generic test so median 7 ngày, tolerance 50% | ghi ít hơn/gấp 3 lần | phát hiện Glue reprocess 4,1× |
| **Task/job state** | `TASK_HISTORY`, post-apply assert, MWAA SLA | task suspended, job bị bỏ | phát hiện 2 ngày không consume stream |
| **Cost** | `ops.cost_daily` union 5 bảng | cháy tiền âm thầm | phát hiện clustering $3.594 |

Cộng thêm 2 nguyên tắc nền: **idempotent** (mọi thứ chạy lại được — MERGE theo business key, không `insert` trần) và **at-least-once được chấp nhận** (stream, Firehose, Snowpipe đều có thể trùng; dedupe ở `unique_key` + `row_number()`). Tôi không cố đạt exactly-once; tôi cố đạt "chạy lại 10 lần vẫn ra 1 kết quả".

Câu hỏi bẫy hay đi kèm: *"vậy nếu test fail thì pipeline dừng hay chỉ alert?"* — Ở Mochi, test critical là `severity: error` và **dừng** (`dbt build --fail-fast`); test không critical mới alert. Nếu tất cả chỉ alert thì bạn có pipeline xanh và dữ liệu sai — đúng lỗi tôi đã mắc.

### 3.4 Mười hai câu general hay gặp — trả lời 2–3 dòng, không lan man

| # | Câu hỏi | Trả lời ngắn (học thuộc ý, đừng học chữ) | Chi tiết |
|---|---|---|---|
| 1 | "Kể về dự án gần nhất" | Bản 60 giây ở [2.1]: 50 bảng, 2 TB/ngày, 5.000 evt/s, 4h→25 phút, $15k→$9,75k | [2.1] |
| 2 | "Team bao nhiêu người, em làm gì?" | 1 Architect + 3 DE + 1 AE. Tôi own ingestion, cost, monitoring; mentor Ken phần dbt/CI. Không lead chính thức | [1.9] |
| 3 | "Data đi từ đâu tới đâu?" | 4 nhóm nguồn: 22 giao dịch + 12 master (=34 bảng Postgres), 10 luồng event (**5 topic × 2 lane**), 6 file đối tác → RAW (42 bảng vật lý) → CURATED → ANALYTICS → BI/Alation | [1.3]–[1.5] |
| 4 | "Kiến trúc tổng thể?" | 2 mặt phẳng: ingestion (S3 là replay buffer) và transform (Stream+Task, dbt, DT) + control plane (MWAA, Terraform, CI) | [1.4] |
| 5 | "Batch hay streaming, chọn cái nào?" | Theo SLA, không theo trend: Finance 07:00 → batch; Ops < 5 phút → streaming. "Real-time tất cả" đắt gấp 3 mà không ai dùng | [1.1] |
| 6 | "Vì sao Snowflake?" | Tách compute/storage cho 3 workload, governance sẵn, không cần platform team. Giá phải trả: bill theo uptime + 60-giây minimum | [3.2] |
| 7 | "Đảm bảo data quality thế nào?" | 380 test, critical là `severity: error` + `store_failures`, contract enforced, freshness + volume anomaly. Test `warn` không tính là test | [02](02-dbt-incremental-data-quality-cicd.md) |
| 8 | "Xử lý trùng/lỗi/retry?" | Idempotent bằng MERGE trên business key + `row_number()`; at-least-once chấp nhận; retry an toàn vì chạy lại 10 lần vẫn 1 kết quả | [3.3] |
| 9 | "Monitoring thế nào?" | 4 lớp: freshness, volume anomaly, task/job state, cost. Alert Slack đọc `run_results.json`, không đọc log | [3.3] |
| 10 | "Cost thì sao?" | Hoá đơn có **3 tờ** (warehouse, serverless, storage). $15k→$9,75k nhờ clustering key đúng, tách ADHOC_S, L→M, incremental, file lớn hơn | [04](04-snowflake-cost-optimization.md) |
| 11 | "Bảo mật/PII?" | Role tách (`DE_PROD`/`DBT_PROD`/`ANALYST`), Snowflake key-pair + AWS OIDC không static key; PII khai báo trong `schema.yml` → `ops.pii_columns` → Alation | [06](06-alation-va-governance.md) |
| 12 | "Điều gì khó nhất / hối tiếc nhất?" | Không phải kỹ thuật mà là **tư duy tối ưu cho "pipeline xanh" thay vì "hệ thống đúng"** — 3 lỗi nặng nhất đều cùng một tư duy đó | [90-appendix](90-appendix-a-to-e.md) [A] |

**Ba câu "general" thực ra là bẫy, chuẩn bị riêng:**

- *"Dự án này em làm một mình à?"* → "Không. Kiến trúc Anand quyết, tôi làm ingestion/transform/cost, Ken làm streaming, Priya làm mart. Tôi nói rõ ranh giới vì bịa chỗ mình không làm là mất uy tín ngay câu tiếp theo."
- *"Có gì em không làm được ở dự án đó?"* → "Tôi không own account-level resource monitor (`ACCOUNTADMIN`), không cấu hình OCF connector của Alation, và chưa từng viết Terraform provider — chỉ dùng và workaround quanh nó."
- *"Nếu bắt đầu lại từ đầu, làm gì trước?"* → "Tuần 1 dựng `ops.cost_daily` + 4 alert. Nghe không 'kỹ thuật', nhưng 3 trong 5 sự cố của tôi đáng lẽ được phát hiện trong 15 phút thay vì 2–3 ngày."

**Nếu bị hỏi "5 sự cố đó rải thế nào trong 13 tháng?"** — 5 sự cố rơi vào **tháng 3 → tháng 7** của dự án (hot shard 08/11/2023 · Glue bookmark 11/12/2023 · duplicate dbt 22/01/2024 · cost spike 03/02/2024 · Alation lineage 04/03/2024), tức giai đoạn **build + hardening**; **6 tháng cuối không còn P1** vì mỗi sự cố đều đóng một lỗ hổng bằng monitor / test / post-apply assert, không bằng "nhắc nhau cẩn thận". Nói thẳng: sự cố **không** rải đều 13 tháng — chúng dồn ở nửa đầu, và đó chính là lý do nửa sau im.

---

## [4] SỰ CỐ THẬT — Ngày thứ 3: pipeline 4 giờ, Finance nhận số lúc 08:30

**Bối cảnh:** đây là sự cố **mở màn** — xảy ra trước cả 5 sự cố trong mục lục, và chính nó là lý do tôi được giao thiết kế lại toàn bộ tầng ingestion + transform. Tôi kể nó đầu tiên vì nó định hình mọi quyết định sau này.

**Phát hiện qua đâu:** không có alert nào. Sếp Hà gọi tôi vào phòng ngày thứ 3, mở dashboard Finance: *"Dashboard này cập nhật lúc 08:30 mỗi sáng. Team Finance họp 07:00. Em xem giúp chị."* Không có lỗi, không có sự cố — chỉ là hệ thống **chậm hơn nghiệp vụ 90 phút mỗi ngày**, và đã như vậy 6 tháng trước khi tôi vào.

**Đo trước khi sửa (bước quan trọng nhất):**

```sql
-- Thời gian từng chặng trong DAG, 14 ngày gần nhất (Snowflake)
select task_id,
       round(avg(datediff('second', start_date, end_date)) / 60, 1) as avg_min
from ops.mwaa_task_instance        -- bảng tôi sync từ MWAA metadata sang Snowflake
where dag_id = 'mochi_batch_daily' and state = 'success'
group by 1 order by avg_min desc;
-- pos_export_wait 38'   ← chờ export CSV của POS (DAG bắt đầu 04:30), CHƯA có DMS
-- glue_raw_load   96'   ← đọc TOÀN BỘ prefix mỗi đêm (không bookmark)
-- snowpipe_load   21'
-- dbt_build      118'   ← full-refresh toàn bộ 140 model mỗi đêm
-- publish          7'
-- tổng           280'  ≈ 4h40; retry 2 lần/tuần đẩy lên 08:30
```

> Lưu ý: đây là baseline **TRƯỚC khi có DMS** — task `pos_export_wait` là chờ file CSV từ POS, không phải DMS. Nếu kể sai tên task này thành `dms_export` thì người phỏng vấn biết ngay tôi đang kể lại sơ đồ chứ không phải đã bóc DAG thật.

**Root cause (3 nguyên nhân, không phải 1):**

| # | Nguyên nhân | Cơ chế | Thiệt hại |
|---|---|---|---|
| 1 | DAG **chờ export CSV** của POS lúc 04:30 | Thiết kế cũ: POS export file, **không có CDC** | +38 phút + rủi ro file trễ |
| 2 | Glue **không dùng bookmark**, đọc lại toàn bộ prefix | Mỗi đêm đọc 3 ngày dữ liệu | 96 phút, 3× chi phí |
| 3 | dbt **full-refresh** 140 model mỗi đêm | `materialized='table'` toàn bộ, không incremental | 118 phút trên `TRANSFORM_L` |

Điều làm tôi nhớ nhất: không ai trong team coi đây là **bug**, vì "nó vẫn ra số, chỉ muộn thôi". Đó là loại vấn đề tệ nhất — không có tín hiệu nào để bám vào.

**Fix (theo thứ tự ROI):**

1. **Tuần 1–2:** DMS `full-load-and-cdc` thay export CSV → DAG bắt đầu 01:00, không phụ thuộc file của POS.
2. **Tuần 2:** bật Glue bookmark + partition `dt=/hour=` → Glue chỉ đọc file mới (**96' → 6'**).
3. **Tuần 3–4:** dbt incremental, `unique_key` là surrogate key, lookback 3 ngày theo `_loaded_at`, `cluster_by order_date` (**118' → 10'**).
4. **Tuần 4:** thêm `dbt source freshness` **đứng trước** `dbt build` — nguồn chưa sẵn sàng thì fail ngay ở bước freshness (~30 giây) thay vì chạy 2 tiếng rồi chết; còn bước **chờ** DMS thì dùng sensor `mode='reschedule'`, `timeout=1800s` như mô tả ở [1.8].
5. **Tuần 5:** CDC trong warehouse (Stream + Task) cho 14 bảng cần soft delete, thay vì full MERGE mỗi đêm.

**Kết quả đo được:** 4 giờ → **25 phút** (04:30–08:30 → 01:00–01:25). Finance có số lúc 01:25, margin 5,5 giờ so với SLA. Cost Snowflake cũng giảm vì không còn full-refresh — đây là lần duy nhất trong dự án **nhanh hơn và rẻ hơn cùng lúc**, và nó đến từ việc bỏ "full reload" chứ không từ mua warehouse to hơn.

**Bài học:** *Thời gian batch phần lớn nằm ở việc **đọc lại dữ liệu cũ**, không nằm ở compute.* Trước khi tăng size warehouse, hãy hỏi "tại sao mình phải đọc lại thứ đã đọc hôm qua". Bài học thứ hai, đắt hơn: **một hệ thống chậm 90 phút mỗi ngày sẽ không bao giờ tự báo** — phải có người định nghĩa SLA và đo nó, nếu không "chậm" trở thành trạng thái bình thường.

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **Hai mặt phẳng (ingestion vs transform)** — ingestion chỉ *đưa dữ liệu vào đúng chỗ, đúng thứ tự*; transform mới được *thay đổi ý nghĩa*. Trộn hai mặt phẳng là nguồn gốc của "không ai biết số này từ đâu ra". Theo cách tôi hiểu khi làm dự án: Glue được phép đổi **kiểu** (CSV string → `timestamp`, thêm `_loaded_at`, đổi tên cột), nhưng **không** được đổi **nghĩa** — tôi từng để Glue vừa convert Parquet vừa `cast numeric(12,4)` cho cột tiền, và khi Finance hỏi "số này lấy từ đâu" tôi không trả lời được vì logic cast nằm ở 2 nơi (Glue script và `stg_order_lines`); một lần DMS đổi precision làm 2 nơi lệch nhau và tôi phải reload từ S3. Cách kiểm tra rẻ nhất: mở 1 file trong `batch_parquet/` so với 1 dòng RAW — nếu khác nhau về **nghĩa** chứ không chỉ về **kiểu** thì đã trộn mặt phẳng. Sai lầm thường gặp là nhét "làm tròn tiền", "gộp refund", "đổi grain" vào Glue vì "ở đó có sẵn dữ liệu" — đúng về hiệu năng, sai về khả năng truy vết.
2. **RAW là replay buffer** — tầng landing 1:1 với nguồn, có `_loaded_at`/`_ingest_ts`/`_seq` và **không** business logic; giá trị thật của nó là khả năng **replay**, không phải khả năng query nhanh. Theo cách tôi hiểu khi làm dự án: RAW là thứ duy nhất cho tôi quyền nói "load lại đi" mà không phải xin lỗi team nguồn — sự cố hot shard mất **842.000 event**, phần cứu được đến từ file Parquet còn trên S3 + `COPY INTO` lại prefix riêng, **không** từ warehouse. Giá phải trả là storage (giữ 3 ngày file gốc) và ~80 giây latency ở chặng S3, đổi lại là một luật cứng: RAW không ai được `update` tại chỗ, sai thì `truncate partition + load lại`. Điều tôi đã trả giá: lúc đầu tôi coi RAW là bảng làm việc và để `ANALYST` ghi tay để "sửa nhanh 40 dòng" — mỗi lần như vậy là một lần khả năng replay mất, và tôi phải thu quyền về chỉ `SELECT`.
3. **Idempotent by design** — mọi bước chạy lại được: MERGE trên business key bất biến + `row_number()` dedupe + lookback theo `_loaded_at`. Không có nó thì mỗi lần retry là một lần rủi ro. Ở Mochi, `unique_key` là surrogate key sinh từ `(order_id, product_id, line_type)` và lookback 3 ngày theo `_loaded_at`; tôi test idempotency bằng cách chạy lại đúng job đó 3 lần trên cùng partition rồi so `count(*)` và `sum(net_revenue)` — lệch 1 dòng là fail, không thương lượng. Điều tôi đã trả giá: dùng `unique_key = (order_id, line_no)` do hệ nguồn sinh ra, partial refund làm `line_no` đổi → MERGE insert thay vì update → **1,4 triệu dòng thừa + $680k doanh thu ảo**. Bài học: "chạy lại được" không phải thuộc tính của framework, nó là thuộc tính của **khoá bạn chọn**.
4. **At-least-once, không phải exactly-once** — Stream, Firehose, Snowpipe đều có thể giao trùng; tôi không cố chặn ở nguồn, tôi dedupe ở đích. Rẻ hơn và đúng hơn. Con số tôi đo được ở Mochi là **0,3% dòng trùng** khi Firehose retry, và tôi xử lý bằng `QUALIFY row_number() over (partition by event_id order by _ingest_ts desc) = 1` ở CURATED + `unique_key` ở dbt — chi phí gần bằng 0. Lý do tôi không đuổi exactly-once: end-to-end qua S3 → SQS → Snowpipe **không** transactional, muốn exactly-once thì phải thêm một state store nữa để vận hành, cho một yêu cầu mà không stakeholder nào đặt ra. Sai lầm thường gặp là tin "không thấy trùng = không có trùng" — tôi chỉ tin sau khi `fct_order_lines` gấp đôi.
5. **Freshness contract (SLA) thay vì "real-time"** — SLA là con số ký với business (07:00, p95 < 5 phút), "real-time" là tính từ marketing. Không có con số thì không có cách nào biết mình đang đúng hay sai. Ở Mochi cùng một stream có 3 con số: **~70 ms** ở lane Lambda cảnh báo (không qua Snowflake), **p50 2'20 / p95 4'** ở lane archive vào warehouse, và **07:00** cho số Finance — mỗi con số đi kèm một người bị gọi khi nó vỡ. Nói "real-time" mà không kèm percentile và người chịu trách nhiệm là nói câu không kiểm chứng được, và trong phỏng vấn nó bị hỏi ngược ngay. Điều tôi đã trả giá: pipeline chạy **4 giờ/đêm, trượt SLA 90 phút suốt 6 tháng** mà không ai gọi đó là lỗi — vì chưa ai viết SLA thành con số và đo nó.

---

## [6] WORK JOURNAL ENTRY

> **2023-09-06, Thứ Tư — ngày thứ 3 của dự án**
>
> Hôm nay sếp Hà mở dashboard Finance và hỏi tôi một câu không có gì kỹ thuật: "sao 08:30 mới có số?". Tôi không biết trả lời. Tôi mới vào 3 ngày, tôi còn đang đọc repo.
>
> Chiều nay tôi ngồi bấm giờ từng chặng. 4 giờ 40 phút. Trong đó **118 phút là dbt full-refresh 140 model** — mỗi đêm xoá và build lại toàn bộ, vì "cho chắc". Và 96 phút Glue đọc lại 3 ngày dữ liệu mỗi đêm, vì bookmark chưa bao giờ được bật. Không có gì hỏng. Chỉ là mọi thứ đều đang làm lại từ đầu, mỗi ngày.
>
> Điều làm tôi hơi sợ: không ai trong team coi đây là vấn đề. Pipeline xanh. Dashboard có số. Muộn 90 phút nhưng "vẫn kịp". Nếu sếp Hà không hỏi, có lẽ tôi cũng sẽ tối ưu mấy thứ khác — và 6 tháng sau vẫn vậy.
>
> Tôi viết ra giấy 3 dòng cho ngày mai: (1) thời gian đang đi đâu, (2) cái gì đang đọc lại thứ đã đọc, (3) cái gì đang ghi lại thứ đã ghi. Anand đọc, gật: "vậy là em hiểu. Bắt đầu từ số 2 đi, nó rẻ nhất".
>
> Việc mai: xin quyền đọc DMS task settings. Tôi nghi export CSV không phải là cách duy nhất.

---

## [7] CÂU HỎI NGƯỢC

> "Bên anh/chị, **ai là người định nghĩa SLA của dữ liệu** — business hay DE? Em hỏi vì ở dự án trước em vào đúng lúc pipeline đã chạy 4 giờ/đêm suốt 6 tháng mà không ai gọi đó là lỗi. Khi SLA không được viết thành con số, 'chậm' trở thành trạng thái bình thường và không ai có trách nhiệm. Em muốn biết ở đây con số đó tồn tại chưa, và ai là người bị gọi lúc 2 giờ sáng khi nó vỡ."

---

## Đọc tiếp

| Nếu được hỏi về | Mở file |
|---|---|
| CDC, stream, task, dynamic table | [01-snowflake-streams-tasks-dynamic-tables.md](01-snowflake-streams-tasks-dynamic-tables.md) |
| dbt, test, CI/CD | [02-dbt-incremental-data-quality-cicd.md](02-dbt-incremental-data-quality-cicd.md) |
| Kinesis, Firehose, Snowpipe, latency | [03-kinesis-firehose-snowpipe.md](03-kinesis-firehose-snowpipe.md) |
| Cost, warehouse, clustering | [04-snowflake-cost-optimization.md](04-snowflake-cost-optimization.md) |
| Terraform, MWAA, CI/CD hạ tầng | [05-iac-va-orchestration.md](05-iac-va-orchestration.md) |
| Alation, lineage, PII, governance | [06-alation-va-governance.md](06-alation-va-governance.md) |
| Bảng hối tiếc, STAR, câu bẫy, cheat-sheet | [90-appendix-a-to-e.md](90-appendix-a-to-e.md) |








