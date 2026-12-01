# CHỦ ĐỀ 3 — Kinesis + Firehose + Snowpipe end-to-end

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

| Thuật ngữ | Là gì |
|---|---|
| **Amazon Kinesis Data Streams (KDS)** | Hàng đợi streaming chia **shard**, giữ record 24 giờ (tối đa 365 ngày), nhiều consumer đọc độc lập. |
| **Shard** | Đơn vị throughput cứng: **1 MB/s hoặc 1.000 records/s** ghi; **2 MB/s** đọc. Mọi thứ về hot shard chỉ là hệ quả của con số này. |
| **Partition key** | Chuỗi quyết định record vào shard nào — qua `MD5(key)` map vào dải băm, **không phải** `hash % n`. |
| **`HashKeyRange`** | Dải số băm mà mỗi shard phụ trách; reshard làm dải này đổi → thứ tự theo key không còn được bảo đảm. |
| **Provisioned vs On-Demand mode** | Provisioned: bạn tự chọn số shard. On-Demand: AWS tự scale (baseline 4 MB/s, 4.000 rec/s) nhưng bạn **không** kiểm soát được shard. |
| **Enhanced fan-out (EFO)** | Cấp **2 MB/s riêng** cho từng consumer, push qua HTTP/2 (`SubscribeToShard`) thay vì poll — giải quyết bài toán **đọc**. |
| **KCL (Kinesis Client Library)** | Thư viện consumer: nhận shard, checkpoint qua bảng lease trong **DynamoDB**, xử lý reshard tự động. |
| **`MillisBehindLatest`** | Độ trễ của consumer so với đầu stream, đo **theo từng shard** — tăng lệch 1 shard là dấu hiệu hot shard. |
| **Producer / Consumer** | Bên ghi vào stream / bên đọc ra. Producer thường là Lambda, KPL agent, hoặc SDK `put_records`. |
| **`PutRecords`** | API ghi theo batch (tối đa 500 record/lần); **mỗi record trong batch đều đếm** vào trần 1.000 rec/s. |
| **Kinesis Data Firehose** | Dịch vụ **managed** đọc từ Kinesis rồi ghi ra S3/Redshift/Splunk theo micro-batch; bạn không quản lý shard, không code consumer. |
| **Delivery stream** | Tài nguyên của Firehose (1 stream = 1 pipeline source → destination). |
| **Buffer hints (60 s / 5 MB)** | Firehose chỉ flush khi chạm **một trong hai** ngưỡng → đây là tham số latency **và** tham số chi phí file nhỏ. |
| **Lambda transform** | Hàm Lambda Firehose gọi **đồng bộ** trên mỗi batch (~1 MB) để biến đổi record; trả về `Ok` / `Dropped` / `ProcessingFailed`. `Dropped` = mất vĩnh viễn. |
| **Format conversion** | Firehose tự đổi JSON → Parquet; **bắt buộc** có schema trong **AWS Glue Data Catalog**, nếu không file lỗi rơi vào `error_output_prefix` mà không ai báo. |
| **Dynamic partitioning** | Firehose tách file theo giá trị field trong record (ví dụ `dt`, `store_id`) thay vì ghi một prefix chung. |
| **Amazon S3** | Object storage; ở đây vừa là **raw zone** vừa là **replay buffer** — lý do tôi không bỏ chặng này. |
| **AWS Glue Data Catalog** | Metastore schema dùng chung cho Athena/Glue/Firehose — "hợp đồng" ngầm của format conversion. |
| **Snowpipe** | Cơ chế load **liên tục** file mới từ stage vào bảng, dùng serverless compute; bill theo giây, **tối thiểu 60 giây mỗi file**. |
| **External stage** | Con trỏ trong Snowflake tới một bucket S3 (`create stage ... url=`) — không copy dữ liệu. |
| **Storage integration** | Object Snowflake giữ quan hệ tin cậy với IAM role (kèm `STORAGE_AWS_IAM_USER_ARN` + `external_id`); thiếu/sai là pipe fail **im lặng**. |
| **`AUTO_INGEST`** | Pipe lắng nghe thông báo S3 qua **SQS queue do Snowflake tự tạo**; bạn chỉ trỏ bucket notification vào ARN đó. |
| **`COPY INTO`** | Lệnh load dữ liệu từ stage vào bảng — thứ Snowpipe thực thi bên trong mỗi lần load file. |
| **Snowpipe Streaming** | API/SDK ghi **trực tiếp** vào bảng, bỏ chặng S3 → latency ~5 giây; đổi lại mất replay buffer và phải tự chạy service. |
| **End-to-end latency** | Tổng thời gian từ `PutRecords` tới lúc query được bảng — dự án tôi p50 **2 phút 20**, p95 **4 phút**. |

---

## [1] CƠ CHẾ THẬT

### 3.1 Shard capacity — con số phải thuộc trước khi thiết kế

Một shard là đơn vị throughput **cứng**, và mọi thứ khác (partition key, hot shard, reshard) chỉ là hệ quả của con số này:

| Hướng | Giới hạn / shard |
|---|---|
| Write | **1 MB/s** hoặc **1.000 records/s** (tuỳ cái nào chạm trước) |
| Read (shared) | **2 MB/s**, tối đa **5 `GetRecords` call/s** — **chia sẻ cho tất cả consumer** |
| Read (enhanced fan-out) | **2 MB/s riêng** cho mỗi consumer đăng ký, push qua HTTP/2 |
| Retention | mặc định 24h, tối đa 365 ngày |

Bài tính shard của tôi: 5.000 events/s, 1 KB/event → 5 MB/s, 5.000 rec/s. Cần `max(5/1, 5000/1000) = 5` shard. Nhưng **records/s là binding constraint ở đây**, không phải MB/s — sai lầm rất phổ biến là chỉ chia MB. Tôi provision **12 shard** = hệ số 2,4× headroom cho peak Black Friday. `PutRecords` cho phép tối đa 500 record/call và **mỗi record trong batch đều đếm** vào 1.000 rec/s.

```bash
aws kinesis describe-stream-summary --stream-name mochi-events \
  --query 'StreamDescriptionSummary.{Shards:OpenShardCount,Mode:StreamModeDetails.StreamMode,Retention:RetentionPeriodHours}'
```

### 3.2 Partition key: hash 128-bit MD5 → dải HashKeyRange

Kinesis lấy `MD5(partition_key)` thành số nguyên 128-bit rồi map vào shard bằng **dải băm liên tục** (mỗi shard có `HashKeyRange`), **không** phải `hash % n`. Hệ quả: khi reshard, mapping đổi, và **thứ tự của một partition key không được bảo đảm xuyên reshard**.

Vì vậy chọn key phải trả lời 2 câu cùng lúc: *có cần thứ tự theo key không?* và *key có phân bố đều không?*

```python
# SAI: cardinality thấp + phân bố lệch
put_events(partition_key=event["store_type"])   # 4 giá trị → dồn vào vài shard
put_events(partition_key=event["store_id"])     # 900 giá trị NHƯNG 3 mega-store = 45% traffic

# ĐÚNG cho case của tôi: không cần ordering theo store, chỉ cần chống trùng
put_events(partition_key=event["order_id"])     # ~7M giá trị/ngày, phân bố đều
```

Trade-off: dùng `order_id` nghĩa là **hai event của cùng một customer có thể vào 2 shard khác nhau** → mất ordering theo customer. Downstream tôi không cần ordering vì MERGE dedupe bằng `event_id` + `updated_at` (chủ đề 1). Nếu cần ordering theo key, phải dùng composite key có salt: `f"{customer_id}#{random.randint(0,N)}"` rồi consumer tự sort lại — nhưng đó là độ phức tạp mua bằng code, không miễn phí.

### 3.3 Enhanced fan-out vs shared throughput

Shared throughput là cái bẫy im lặng: **2 MB/s và 5 `GetRecords`/s chia cho TẤT CẢ consumer** của shard đó. Có 3 consumer (Firehose, Lambda realtime-alert, KCL backfill) → mỗi cái còn ~0,67 MB/s, và `GetRecords` bị `ProvisionedThroughputExceededException` khi 3 consumer poll đồng thời. Khi tôi bật EFO cho consumer Lambda, hạn mức thành **2 MB/s riêng** mỗi consumer, push qua `SubscribeToShard` (HTTP/2, latency ~70 ms thay vì poll 200 ms–1 s), và **không** còn chiếm hạn mức `GetRecords` của Firehose.

```bash
aws kinesis register-stream-consumer \
  --stream-arn arn:aws:kinesis:ap-southeast-1:123456789012:stream/mochi-events \
  --consumer-name mochi-realtime-alerts

aws kinesis describe-stream-consumer \
  --stream-arn arn:aws:kinesis:ap-southeast-1:123456789012:stream/mochi-events \
  --consumer-name mochi-realtime-alerts \
  --query 'ConsumerDescription.ConsumerStatus'   # phải ACTIVE mới dùng được
```

Chi phí: EFO bill **theo giờ-consumer-shard** (~$0,015/consumer-shard/giờ). 12 shard × 1 consumer = ~$0,18/giờ ≈ **$131/tháng**. Đắt hơn shared ($0) nhưng rẻ hơn rất nhiều so với việc mất 842.000 event.

### 3.4 Firehose: buffer 60s/5MB + Lambda transform + Parquet

Firehose là "micro-batch writer". Hai buffer hint quyết định latency:

```hcl
resource "aws_kinesis_firehose_delivery_stream" "events" {
  name        = "mochi-events-to-s3"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.events.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose.arn
    bucket_arn          = aws_s3_bucket.raw.arn
    prefix              = "events/dt=!{partitionKeyFromQuery:dt}/hour=!{partitionKeyFromQuery:hour}/"
    error_output_prefix = "events_errors/!{firehose:error-output-type}/"
    buffering_interval  = 60     # giây (default 300)
    buffering_size      = 5      # MB   (default 5)

    processing_configuration {
      enabled = true
      processors {
        type = "Lambda"
        parameters { parameter_name = "LambdaArn"
                     parameter_value = "${aws_lambda_function.transform.arn}:$LATEST" }
        parameters { parameter_name = "NumberOfRetries"
                     parameter_value = "3" }
        parameters { parameter_name = "BufferSizeInMBs"
                     parameter_value = "1" }
        parameters { parameter_name = "BufferIntervalInSeconds"
                     parameter_value = "60" }
      }
    }

    # format conversion Parquet — BẮT BUỘC có schema trong Glue Data Catalog
    data_format_conversion_configuration {
      input_format_configuration {
        deserializer { hive_json_ser_de {} }
      }
      output_format_configuration {
        serializer { parquet_ser_de {} }
      }
      schema_configuration {
        database_name = "mochi_raw"
        table_name    = "events"
        role_arn      = aws_iam_role.firehose.arn
        region        = "ap-southeast-1"
      }
    }

    dynamic_partitioning_configuration { enabled = true }
  }
}
```

Bốn điều tôi học bằng máu ở Firehose:

1. **`buffering_interval = 60` không có nghĩa latency 60s.** Firehose còn phải gọi Lambda (đồng bộ, timeout 5 phút), rồi mới PUT S3. Latency thật của tôi: p50 **14 s**, p95 **48 s** sau khi buffer flush.
2. **Format conversion cần Glue Catalog schema** đúng cột; nếu Lambda transform đổi schema mà không update Glue table → Firehose ghi file lỗi vào `error_output_prefix`, **không** báo động. Tôi đặt alarm trên `DeliveryToS3.DataFreshness` và `DeliveryToS3.Success`.
3. **At-least-once**: Firehose có thể ghi trùng khi retry → downstream phải dedupe bằng `event_id`. Tôi từng đo 0,3% dòng trùng.
4. **Lambda transform nhận batch ~1 MB**, phải trả lại `recordId` + `result` (`Ok`/`Dropped`/`ProcessingFailed`). Record `Dropped` **mất luôn** — tôi map mọi lỗi parse thành `ProcessingFailed` để nó vào error prefix, không bao giờ `Dropped`.

```python
import base64, json

def lambda_handler(event, context):
    out = []
    for rec in event["records"]:
        try:
            payload = json.loads(base64.b64decode(rec["data"]))
            payload["_ingest_ts"] = rec["approximateArrivalTimestamp"]
            out.append({"recordId": rec["recordId"], "result": "Ok",
                        "data": base64.b64encode(json.dumps(payload).encode()).decode()})
        except Exception:
            # KHÔNG dùng "Dropped" — dropped là mất vĩnh viễn
            out.append({"recordId": rec["recordId"], "result": "ProcessingFailed",
                        "data": rec["data"]})
    return {"records": out}
```

### 3.5 Snowpipe: Storage Integration + AUTO_INGEST + SQS

```sql
create or replace storage integration mochi_s3_int
  type = external_stage
  storage_provider = 'S3'
  storage_aws_role_arn = 'arn:aws:iam::123456789012:role/snowflake-mochi-s3'
  enabled = true
  storage_allowed_locations = ('s3://mochi-raw/events/');

desc integration mochi_s3_int;
-- lấy STORAGE_AWS_IAM_USER_ARN và STORAGE_AWS_EXTERNAL_ID → gắn vào trust policy của role
```

```sql
create or replace file format raw.parquet_fmt type = parquet;

create or replace stage raw.mochi_stage
  url = 's3://mochi-raw/events/'
  storage_integration = mochi_s3_int
  file_format = raw.parquet_fmt;

create or replace pipe raw.events_pipe
  auto_ingest = true
  as
  copy into raw.events
  from @raw.mochi_stage
  file_format = (format_name = raw.parquet_fmt)
  match_by_column_name = case_insensitive
  on_error = 'SKIP_FILE_1%'      -- cho phép tối đa 1% dòng lỗi / file
  purge = false;                 -- giữ file để replay

select system$pipe_status('RAW.PUBLIC.EVENTS_PIPE');   -- executionState, pendingFileCount
```

`AUTO_INGEST = TRUE` khiến Snowflake tự tạo một **SQS queue** và trả ARN của nó qua `SYSTEM$PIPE_STATUS().notificationChannelName`. Bạn **không tạo queue** — bạn trỏ S3 bucket notification vào ARN đó:

```hcl
resource "aws_s3_bucket_notification" "raw" {
  bucket = aws_s3_bucket.raw.id
  queue {
    queue_arn     = var.snowpipe_sqs_arn      # ARN lấy từ SYSTEM$PIPE_STATUS
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "events/"
    filter_suffix = ".parquet"
  }
}
```

IAM role của Snowflake cần: `s3:GetBucketLocation`, `s3:GetObject`, `s3:GetObjectVersion`, `s3:ListBucket`, `s3:ListBucketVersions`, `s3:GetBucketNotification`, `s3:PutBucketNotification`.

**Cái bẫy chi phí của Snowpipe:** bill theo giây, **tối thiểu 60 giây mỗi lần load file**. Firehose buffer 60s + 5MB → với 5 MB/s, mỗi file ~5 MB → 60 file/giờ = 1.440 file/ngày → 1.440 × 60 s = 24 giờ serverless compute/ngày. Nếu file chỉ 300 KB thì **vẫn** bị tính 60 s. Cho nên tôi **tăng buffer lên 128 MB** cho các topic throughput cao (file 25/giờ thay vì 60), chấp nhận latency tăng để giảm chi phí. Đây là trade-off tôi phải giải thích với Architect 2 lần.

### 3.6 Tính end-to-end latency (con số thật)

| Chặng | p50 | p95 |
|---|---|---|
| Producer → `PutRecords` ACK | 0,03 s | 0,12 s |
| Kinesis → Firehose buffer tích đủ 60 s / 5 MB | 22 s | 60 s |
| Lambda transform (1 MB/batch) | 0,4 s | 0,9 s |
| Firehose PUT S3 | 14 s | 48 s |
| S3 event → SQS → Snowpipe nhận thông báo | 20 s | 55 s |
| Snowpipe load file Parquet 5 MB → `raw.events` | 26 s | 58 s |
| **Tổng (raw.events query được)** | **~2 phút 20 giây** | **~4 phút** |

Nếu muốn < 30 giây thì phải bỏ hẳn chặng S3: **Snowflake Snowpipe Streaming** (`snowflake-ingest-sdk` / Kafka connector) ghi trực tiếp vào bảng → p50 ~5 s. Tôi đề xuất nhưng Architect từ chối vì 2 lý do: mất S3 làm replay buffer, và SDK chạy trong service tự quản (thêm 1 thứ để vận hành). Đó là quyết định đúng với SLA "dưới 5 phút" của business.

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"Streaming là phần duy nhất tôi từng làm sập SLA công ty, nên tôi kể thật. Bọn tôi có 5.000 events/s, 1 KB/event, provision 12 shard Kinesis — tính theo **records/s** chứ không phải MB/s, vì 5.000 rec/s mới là binding constraint. Cái tôi làm sai nằm ở **partition key**: tôi chọn `store_id` vì 'cần ordering theo cửa hàng'. 900 giá trị nghe có vẻ đủ cardinality, nhưng 3 hyper-store chiếm 45% traffic, và hash của 2 trong 3 cái đó rơi vào cùng một shard. Shard đó nhận 1.480 events/s — vượt cả 1.000 rec/s lẫn 1 MB/s.

Hậu quả: `ProvisionedThroughputExceededException` từ 06:20, producer retry 3 lần rồi bỏ, và tôi **không đặt alarm** trên metric đó. 3 giờ sau mới phát hiện — `dbt source freshness` fail là thứ duy nhất báo. 842.000 event mất thật, phải backfill từ RDS qua DMS cho 4 bảng.

Điều tôi tự hào: tôi không 'fix bằng cách thêm shard'. Tôi đổi partition key sang `order_id` — 7 triệu giá trị/ngày, phân bố đều — chấp nhận mất ordering theo customer, vì downstream MERGE dedupe bằng `event_id` nên ordering không còn ý nghĩa. Đồng thời reshard 12 → 24 shard và bật enhanced fan-out cho consumer Lambda để nó không giành 2 MB/s với Firehose. Tổng tăng $131/tháng tiền EFO — rẻ hơn 842k event.

Trade-off còn lại: latency end-to-end của tôi là p50 2 phút 20, không phải 'real-time'. Tôi cân nhắc Snowpipe Streaming để xuống 5 giây nhưng bỏ, vì mất S3 làm replay buffer — và chính S3 đã cứu tôi một phần trong sự cố này. Nếu SLA là 'dưới 30 giây' thì tôi làm khác, nhưng SLA thật là 5 phút, và tôi không đổi kiến trúc vì một chữ 'real-time' trên slide. Hối tiếc lớn nhất: một dòng CloudWatch alarm rẻ hơn 3 giờ sự cố và 842.000 event."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Hot shard là gì, làm sao phát hiện trước khi nó nổ?"**

Hot shard = một shard nhận tỷ lệ traffic cao hơn hẳn vì partition key phân bố lệch: cardinality thấp, hoặc cardinality cao nhưng skew (3 mega-store chiếm 45%). Kinesis **không** tự chia lại — nó chỉ throttle. Phát hiện: (a) CloudWatch `WriteProvisionedThroughputExceeded` và gap `IncomingRecords - SuccessfulRecords`, (b) `MillisBehindLatest` tăng lệch ở đúng 1 shard, (c) chủ động: hash toàn bộ danh sách key ứng viên ra 128-bit rồi map vào `HashKeyRange`, vẽ histogram **trước** go-live — tôi làm script Python 30 dòng, và nó lẽ ra phải nằm trong design doc từ tháng 9. Chống gốc: key cardinality cao + phân bố đều, hoặc key tổng hợp có salt.

**Q2: "Enhanced fan-out giải quyết gì mà tăng shard không giải quyết được?"**

Tăng shard giải quyết **write**; EFO giải quyết **read**. Với shared throughput, mỗi shard chỉ có 2 MB/s và 5 `GetRecords`/s **chia cho mọi consumer** — 3 consumer thì mỗi cái 0,67 MB/s và tranh chấp `GetRecords`, sinh `ProvisionedThroughputExceededException` ở phía đọc dù write hoàn toàn khỏe. EFO cấp 2 MB/s riêng cho từng consumer và push qua HTTP/2 (`SubscribeToShard`), latency ~70 ms thay vì poll 1 giây. Chi phí ~$0,015/consumer-shard/giờ: 12 shard × 1 consumer ≈ $131/tháng. Tôi chỉ bật cho consumer cần latency thấp; consumer backfill chạy theo giờ dùng shared cho rẻ.

**Q3: "Tại sao không dùng Snowpipe Streaming? Nếu dùng thì mất gì?"**

Snowpipe Streaming ghi trực tiếp từ client vào bảng qua SDK, bỏ 3 chặng (S3, SQS, file-level load) nên p50 từ 2 phút 20 xuống ~5 giây, và không bị minimum 60 giây/file. Nhưng mất 3 thứ: (1) **S3 không còn là replay buffer** — sự cố hot shard của tôi được cứu một phần nhờ file Parquet còn trên S3; (2) phải tự vận hành service chạy SDK (hoặc Kafka connector) thay vì một delivery stream managed; (3) chi phí theo row khó dự đoán hơn theo file. Tôi ở lại Firehose vì SLA là 5 phút chứ không phải 5 giây, và vì tôi đánh đổi latency lấy khả năng replay — quyết định Architect duyệt, không phải sở thích của tôi.

---

## [4] SỰ CỐ THẬT — Hot shard, mất 842.000 event trong 3 giờ

**Phát hiện qua đâu:** 09:12, `dbt source freshness` fail (`error_after: 6 hour`) trên source `raw.events`. Đó là lần duy nhất trong dự án cái test freshness cứu tôi.

**Debug (theo đúng thứ tự):**

```bash
# 1. Pipe không lỗi, Firehose không lỗi, Kinesis stream vẫn ACTIVE.
#    Triệu chứng duy nhất: số event ít hơn bình thường ~15%.
```

```bash
# 2. CloudWatch: write throttle trên Kinesis
aws cloudwatch get-metric-statistics --namespace AWS/Kinesis \
  --metric-name WriteProvisionedThroughputExceeded \
  --dimensions Name=StreamName,Value=mochi-events \
  --start-time 2023-11-08T05:00:00Z --end-time 2023-11-08T10:00:00Z \
  --period 300 --statistics Sum
# → từ 06:20, giá trị nhảy từ ~0 lên 12.000–19.000 mỗi 5 phút
```

```bash
# 3. Đối chiếu vào/ra để đo lượng mất
# IncomingRecords  : 4.180/s trung bình (kỳ vọng 5.000)
# SuccessfulRecords: 4.096/s
# chênh 84/s × 10.800 s ≈ 907.000; sau khi trừ retry thành công → 842.000 mất thật
# Dimension ShardId cho thấy 96% throttle nằm ở shardId-000000000004
```

```sql
-- 4. Xác nhận từ phía Snowflake: đếm theo phút để thấy "hố"
select date_trunc('minute', _ingest_ts) as m, count(*) as n
from raw.events
where _ingest_ts between '2023-11-08 05:00' and '2023-11-08 10:00'
group by 1 order by 1;
-- 06:20 → 09:20 tụt ~15%, KHÔNG bằng 0 vì chỉ 1/12 shard bị throttle
```

**Root cause:** partition key `store_id`, hash của 2 hyper-store rơi cùng `shardId-000000000004` → shard đó 1.480 rec/s (vượt 1.000) và 1,48 MB/s (vượt 1,0). Producer (boto3 `put_records`, `Config(retries={'max_attempts': 3})`) bỏ record sau 3 lần; `FailedRecordCount` không có alarm; CloudWatch alarm duy nhất đặt trên `StreamStatus` — luôn `ACTIVE`.

**Fix (theo thứ tự thực hiện):**
1. Đổi partition key sang `order_id` ở producer — deploy bằng feature flag 10% → 50% → 100% trong 40 phút.
2. Reshard 12 → 24 (`UpdateShardCount`, `UNIFORM_SCALING`) — 6 phút, không mất event nhưng iterator của consumer phải chuyển shard.
3. Bật EFO cho Lambda consumer.
4. Backfill 842.000 event từ RDS qua DMS task `mochi-orders-backfill` với `WHERE updated_at BETWEEN '2023-11-08 06:00' AND '2023-11-08 10:00'` → ghi vào S3 prefix `events_backfill/` → `COPY INTO` **trực tiếp**, không qua pipe (để không trộn với luồng chính).
5. Thêm 4 alarm: `WriteProvisionedThroughputExceeded`, gap `IncomingRecords - SuccessfulRecords`, `MillisBehindLatest`, `DeliveryToS3.DataFreshness`.

**Bài học:** *Không có shard "trung bình" — chỉ có shard chết và shard còn sống.* Cardinality của partition key **không** đảm bảo phân bố đều; phải hash-thử trước go-live. Tôi thêm bước "hash distribution test" vào checklist design review: chạy trên 1 ngày dữ liệu thật, nếu shard nóng nhất > 2× shard trung bình thì block release.

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **1 MB/s – 1.000 rec/s per shard** — trần write của một shard; tôi luôn tính cả hai và lấy `max()`, vì records/s mới là thứ giết tôi chứ không phải MB.
2. **Partition key hash** — `MD5(key)` map vào `HashKeyRange` của shard, không phải modulo; nên "900 giá trị" không có nghĩa là "chia đều 12 shard".
3. **Enhanced fan-out** — thuê riêng 2 MB/s cho một consumer, ~$0,015/consumer-shard/giờ; tôi bật cho consumer cần latency, tắt cho backfill.
4. **Buffer hints (60s/5MB)** — Firehose chỉ ghi khi chạm **một trong hai** ngưỡng; hạ xuống 60 s làm latency tốt hơn nhưng đẻ ra nhiều file nhỏ → đắt Snowpipe.
5. **Snowpipe 60-giây minimum** — mỗi lần load file tính tối thiểu 60 giây compute, nên số **file** quan trọng hơn số **dòng**; đây là lý do tôi đẩy buffer lên 128 MB.

---

## [6] WORK JOURNAL ENTRY

> **2023-11-08, Thứ Tư — ngày thứ 66**
>
> 09:12, Slack của Analytics Engineer: "dashboard realtime chết từ sáng". Tim tôi rơi xuống. 20 phút sau tôi biết mình mất 842.000 event.
>
> Cái làm tôi đau không phải con số, mà là tôi **đã** nhìn thấy dấu hiệu. Tuần trước tôi mở CloudWatch, thấy `WriteProvisionedThroughputExceeded` có vài spike nhỏ, tôi nghĩ "chắc do retry của boto3, không sao". Tôi đã chọn không đặt alarm vì "thêm alarm nữa thì nhiễu". Đúng cái tư duy đã hại tôi ở dbt.
>
> Chiều nay họp với Architect. Anh ấy nói một câu tôi ghi vào sổ: "partition key không phải chỗ để thể hiện ý định business, nó là chỗ để cân bằng tải". Tôi đổi sang `order_id`, mất ordering theo customer — nhưng thật ra tôi chưa bao giờ cần.
>
> 21:40, backfill xong. Tôi ngồi viết script hash distribution test, 30 dòng Python. Lẽ ra nó phải có từ tháng 9.

---

## [7] CÂU HỎI NGƯỢC

> "Bên anh/chị đang chọn latency nào cho lớp ingestion: **dưới 1 phút** (Snowpipe Streaming / direct write) hay **2–5 phút** (Firehose → S3 → Snowpipe)? Và ai là người own chi phí của file nhỏ — vì Snowpipe tính tối thiểu 60 giây mỗi file, nên quyết định buffer hint ở Firehose thực chất là quyết định chi phí của team khác. Em hỏi để biết ở đây quyền quyết định đó nằm ở DE hay platform."

---

---



---





---