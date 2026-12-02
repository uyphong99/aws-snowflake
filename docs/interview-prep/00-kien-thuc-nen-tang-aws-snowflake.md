# KIẾN THỨC NỀN TẢNG — AWS + SNOWFLAKE (mức Senior Data Engineer)

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · File **nền tảng** — đọc trước file 01–06, hoặc quay lại đây mỗi khi bị hỏi "tại sao lại phải làm thế".
>
> **Cách đọc:** mỗi mục có đúng 3 lớp — **(a) cơ chế bên dưới**, **(b) con số thật của Mochi**, **(c) bẫy khi scale / vận hành / phỏng vấn**. Không có phần định nghĩa khái niệm.
>
> **Bất biến số liệu** (dùng xuyên suốt bộ playbook): 1 credit = **$3** · XS 1 / S 2 / M 4 / L 8 credit-giờ · **2 TB/ngày** batch · **5.000 event/s** (~41 triệu event/ngày) · 50 bảng nguồn, RAW 42 bảng · 14 bảng CDC, 8 bảng SCD2, 140 model dbt, 380 test · warehouse **3 lõi** `DEV_XS` (dev) · `BATCH_M` (load) · `TRANSFORM_L` (batch transform), cộng `TRANSFORM_XS`/`TRANSFORM_M` (task & dynamic table), `ADHOC_S` (analyst), `OPS_XS` (monitoring).

## Bản đồ 4 phần

| Phần | Trả lời câu hỏi | Dùng khi |
|---|---|---|
| **1. Snowflake internals & vận hành** | Tiền compute tính thế nào · dữ liệu nằm ở đâu · Stream/Task/Dynamic Table khác nhau ở cơ chế nào | câu hỏi "vì sao đắt / vì sao chậm / vì sao mất data" |
| **2. AWS ingestion, streaming, orchestration** | Dữ liệu đi từ Postgres/Kinesis vào Snowflake qua những chặng nào, mỗi chặng cam kết gì | câu hỏi thiết kế pipeline, latency, replay |
| **3. Tư duy hệ phân tán** | Ranh giới trách nhiệm · at-least-once · idempotency · đo SLA | câu hỏi "nếu chạy lại / nếu trễ / nếu mất" |
| **4. Bảng đối chiếu** | Các cặp khái niệm dễ nhầm | ôn 10 phút trước buổi phỏng vấn |

---

## PHẦN 1 — SNOWFLAKE INTERNALS & VẬN HÀNH

### 1.1 Tách compute và storage — cái gì nằm ở đâu, và cái gì **mất** khi suspend

**Cơ chế.** Snowflake có 3 lớp, và mọi câu hỏi về cost/latency đều là câu hỏi "tôi đang trả tiền cho lớp nào":

| Lớp | Chứa gì | Ai trả tiền | Mất khi warehouse suspend? |
|---|---|---|---|
| **Storage** | Micro-partition (nén, cột) + metadata min/max trong object store | $23/TB-tháng + Time Travel + Fail-safe | Không |
| **Compute** (virtual warehouse) | Node compute + **local SSD cache** + memory | Credit theo **giây warehouse đang chạy** | **Mất local cache** → query sau đọc lại từ S3 |
| **Services** | Parser, optimizer, transaction manager, **result cache**, metadata ops | Miễn phí (một phần cloud services, cap ~10% compute) | Không |

Hệ quả thực dụng:

- `SHOW TABLES`, `CREATE TASK`, `SYSTEM$STREAM_HAS_DATA()` là **metadata op** → không cần warehouse, không tốn credit.
- `SELECT`, `COPY INTO`, `MERGE`, và **DDL có đọc dữ liệu** (ví dụ `CREATE TABLE AS SELECT`) mới cần warehouse.
- **Result cache** (24 giờ) trả lại kết quả y hệt cho cùng query text + dữ liệu chưa đổi → **0 credit**. Nó sống qua suspend, nhưng bị **invalidate bởi bất kỳ DML nào** trên bảng nguồn. Với `RAW` load liên tục 2 TB/ngày, result cache gần như vô dụng — đây là lý do dashboard BI phải trỏ vào `ANALYTICS` (đổi 1 lần/ngày), không trỏ vào `RAW`.

**Bẫy.**

1. **Suspend/resize là mất cache.** Pipeline 5 phút/lần với `auto_suspend = 60` gần như luôn chạy trên cache lạnh → mọi query đọc từ S3. Muốn cache có giá trị thì phải chấp nhận warehouse thức lâu hơn — và đó là **quyết định tiền**, không phải kỹ thuật.
2. **Warehouse không chia sẻ cache.** `TRANSFORM_M` và `TRANSFORM_L` đọc cùng một bảng = 2 lần đọc S3. Tách warehouse để cô lập chi phí thì phải chấp nhận mất cache chung.
3. **Tăng size không giảm `bytes_scanned`.** Size chỉ giảm wall-time (và credit = size × time nên gần như hoà); tăng size chỉ thắng thật khi query **spill** hoặc khi cần latency. Muốn giảm tiền thì phải giảm **dữ liệu đọc** (pruning, clustering, incremental) — không phải mua máy to hơn.
4. **Query xếp hàng vẫn tính tiền.** Khi vượt concurrency của warehouse, query vào queue: wall-clock tăng, credit không tăng — nhưng warehouse **vẫn đang chạy**, nên idle tail vẫn bị bill. Đây là lý do "chậm" và "đắt" thường đi cùng nhau mà không ai nối được hai hiện tượng.

> **Câu chốt khi phỏng vấn:** *"Storage rẻ, compute đắt, và compute bị tính theo thời gian **thức** chứ không theo thời gian **làm việc**. Mọi tối ưu của tôi quy về một câu: giảm số giây warehouse thức và giảm số byte phải đọc."*

### 1.2 Warehouse và credit — công thức duy nhất cần thuộc

**Cơ chế.** Mỗi bậc size gấp đôi số node **và** gấp đôi credit:

| Size | Credit/giờ | $/giờ (@$3) | | Size | Credit/giờ | $/giờ (@$3) |
|---|---|---|---|---|---|---|
| XS | 1 | $3 | | XL | 16 | $48 |
| S | 2 | $6 | | 2XL | 32 | $96 |
| M | 4 | $12 | | 3XL | 64 | $192 |
| L | 8 | $24 | | 4XL–6XL | 128–512 | $384–$1.536 |

Ba sự thật quyết định hoá đơn:

1. **Bill theo giây, nhưng mỗi lần resume có mức tối thiểu 60 giây.** Query 3 giây trên XS = 60 giây credit (0,0167 credit ≈ **$0,05**); cùng query trên L = 0,133 credit ≈ **$0,40**. Giá khác 8 lần vì **minimum**, không vì độ khó.
2. **`auto_suspend` mặc định 600 giây**, tối thiểu 60; đặt `0` = **không bao giờ tự suspend**. `auto_resume = true` mặc định: query đến là bật — muốn chặn hẳn thì `revoke USAGE`, không phải suspend.
3. **Bill theo thời gian warehouse *thức*, không theo `total_elapsed_time` của query.** Idle tail sau query cuối là tiền thật.

**Công thức một chu kỳ:**

```text
billable_giây = max(query_runtime, 60) + idle_tail        (idle_tail <= auto_suspend)
credit        = billable_giây / 3600 * credit_per_hour(size)
```

Và bất đẳng thức biến mọi thứ thành thảm hoạ:

```text
nếu query_runtime + auto_suspend  >=  task_interval
    → warehouse không bao giờ kịp suspend  →  chạy 24/7  =  24 * size_credit * $3 mỗi ngày
```

**Ba con số thật của Mochi:**

| Case | Tính | Kết quả |
|---|---|---|
| Task 5 phút, runtime 40s, `auto_suspend = 60` | (40 + 60)s × 288 lượt = 28.800s = 8 giờ | **8 credit/ngày = $24/ngày = $720/tháng** cho 1 task merge vài chục nghìn dòng |
| Cùng task nhưng runtime 240s | (240 + 60) = 300s = đúng interval → không suspend | **24 credit/ngày = $72/ngày = $2.160/tháng** |
| 3 task 5 phút lệch nhau 100 giây trên cùng warehouse | mỗi query reset đồng hồ idle | warehouse **thức 24/7** dù mỗi task chỉ chạy 40s |

**Các cách chữa — và giá phải trả:**

| Kỹ thuật | Tác động đo được | Giá phải trả |
|---|---|---|
| Gộp 11 task nhỏ thành **1 root task gọi procedure** | 8 → **2,6 credit/ngày** | Mất retry riêng từng bảng → phải `try/catch` trong procedure, log rồi đi tiếp |
| Giãn interval 5' → 15' cho bảng ít thay đổi | −66% số lần resume | Latency CDC tăng (chấp nhận được vì bảng ít đổi) |
| Chỉ đặt `auto_suspend = 60` khi `runtime < interval − 60` | Tránh 24/7 | Query ad-hoc có cold start |
| `ADHOC_S` + `STATEMENT_TIMEOUT_IN_SECONDS = 300` cho analyst | Chặn query "lạc" trên `TRANSFORM_L` (8 credit/giờ) | 91% query < 60s gần như không chậm hơn; 9% còn lại phải xin quyền |
| Resource monitor ở **110%** thay vì 100% | Không kill dbt run giữa chừng | Chấp nhận overshoot 10% có kiểm soát |

> **Bẫy phỏng vấn hay gặp:** "Bill theo giây hay theo phút?" → *"Theo giây, nhưng tối thiểu 60 giây mỗi lần resume — và chính cái minimum đó, không phải đơn giá, mới là thứ quyết định hoá đơn của workload rời rạc."*

**Serverless task — khác biệt ở cơ chế, không chỉ ở giá.**

```sql
create or replace task curated.t_merge_small_dims
  user_task_managed_initial_warehouse_size = 'XSMALL'   -- không có tham số warehouse
  schedule = '5 minute'
  target_completion_interval = '2 minute'
as call curated.sp_merge_small_dims();
```

| | Warehouse task | Serverless task |
|---|---|---|
| Compute | Warehouse bạn quản lý | Snowflake cấp, tự co giãn |
| Đơn giá | 1× (XS = 1 credit/giờ) | **1,5×** XS tương đương (≈1,5 credit/giờ) |
| Idle tail | Có (tới `auto_suspend`) | **Không có warehouse để thức** |
| Cost nằm ở đâu | `warehouse_metering_history` | `serverless_task_history` (dashboard hay bỏ sót) |
| Cache | Có local cache | Không kiểm soát được |

Bài tính: task 20 giây → `20/3600 × 1,5 = 0,0083 credit` ≈ $0,025/lần; 288 lần/ngày ≈ **$7,2/ngày** — rẻ hơn hẳn warehouse XS có tail 60s (8 credit/ngày). Nhưng task merge 5 phút thì 1,5× premium **đắt hơn** warehouse XS có tail. Ngưỡng thực dụng của tôi: **< 60 giây thì serverless, > 60 giây thì warehouse**.

### 1.3 Micro-partition, pruning, clustering — và cái giá thật của `full-refresh`

**Cơ chế.** Một bảng Snowflake là **tập hợp micro-partition bất biến** (~50–500 MB chưa nén, lưu theo cột). Mỗi partition có metadata trong metadata store: **min/max từng cột**, số null, số distinct. Truy vấn không đọc partition nếu min/max chứng minh không có dòng thoả điều kiện — gọi là **pruning**.

Ba hệ quả mà người mới hay bỏ qua:

1. **Không có partition do người dùng định nghĩa.** "Partition by `dt`" trong Snowflake chỉ có nghĩa là *filter theo `dt` để prune*, không phải thư mục vật lý như Hive/S3. Đừng nói "tôi partition bảng" — nói "tôi filter theo cột dẫn xuất từ thời gian và để pruning làm việc".
2. **Thứ tự vật lý = thứ tự ghi.** Bảng append theo thời gian (RAW, event) tự có clustering tự nhiên theo thời gian → filter `_loaded_at`/`order_date` gần như miễn phí. `UPDATE`/`DELETE` nhiều tạo partition mới chồng chéo → pruning xấu dần mà không ai đổi gì.
3. **Ba con số để chẩn đoán**, không phải cảm nhận:

```sql
-- a) pruning: 40.000/1.200.000 = 3% → tốt | 1.150.000/1.200.000 = 96% → full scan
select query_id, partitions_scanned, partitions_total, bytes_scanned
from snowflake.account_usage.query_history where query_id = '<id>';

-- b) chất lượng clustering: average_depth 1,0–1,5 tốt, > 4 là gần như vô nghĩa
select system$clustering_information('RAW.PUBLIC.ORDERS', '(order_date)');

-- c) phân bố theo cột: filter trên cột không tương quan với thứ tự ghi = quét gần hết
select system$clustering_information('CURATED.ORDERS');
```

**Clustering key — khi nào đáng tiền, khi nào là cách đốt tiền nhanh nhất.**

| | Clustering tốt | Clustering tệ (case thật của tôi) |
|---|---|---|
| Key | `order_date` | `order_id` (7 triệu giá trị/ngày) |
| `average_depth` | 1,31 | **11,8** |
| Chi phí | 95 credit recluster một lần (~$285) | **1.198 credit/tháng = $3.594** — và **không hiện** trong `warehouse_metering_history` |
| Vì sao | Filter lớn đều theo ngày | Mỗi dòng một giá trị → không prune được gì, chỉ tốn công giữ thứ tự |

Nguyên tắc tôi dùng: **cluster theo cột xuất hiện trong `WHERE` của các scan lớn (thường là ngày), cardinality vừa phải (hàng triệu, không phải hàng chục triệu/ngày), tối đa 3 cột.** Clustering key **không** phải `unique_key` hay join key mặc định — và nó **không miễn phí**: mỗi lần DML phải duy trì thứ tự (DML chậm hơn) và automatic clustering chạy serverless (tiền riêng).

**Bẫy pruning hay gặp trong phỏng vấn:**

- `where to_date(created_at) = '2024-01-01'` → **không prune** (hàm trên cột). Dùng `created_at >= '2024-01-01' and created_at < '2024-01-02'`.
- Filter trên cột **không** tương quan thứ tự ghi (`customer_id` trên bảng load theo thời gian) → 96% partition bị đọc.
- `QUALIFY row_number() = 1` **không** giảm scan — nó lọc sau khi đã đọc.
- `LIKE '%abc%'`, `OR` giữa nhiều cột, `IN` hàng nghìn giá trị → pruning kém. Điểm tra cứu chính xác trên cột cardinality cao thì dùng **Search Optimization** (serverless, có giá riêng), không phải clustering.

**`full-refresh` — 5 thứ thực sự xảy ra, không chỉ là "chạy lại từ đầu":**

| Việc bạn nghĩ | Việc thực tế |
|---|---|
| "Chỉ rebuild lại bảng" | Ghi lại **toàn bộ** bảng: 2 TB đọc + 2 TB ghi; 118 phút full-refresh so với 10 phút incremental (chủ đề 0) |
| "Storage không đổi" | Phiên bản cũ vẫn còn cho Time Travel → storage tăng tạm thời; Fail-safe giữ tiếp 7 ngày **không tắt được** |
| "Không ảnh hưởng downstream" | Result cache và mọi `_dbt_tmp` downstream invalidate → chuỗi model phía sau chạy lại |
| "Bảng này không có stream" (nếu có) | `CREATE OR REPLACE TABLE` / `TRUNCATE` làm **stream STALE** → mất offset, CDC đứt, phải tạo lại stream + full reload |
| "Snapshot sẽ tự xử lý" | Snapshot `strategy: check` thấy **mọi dòng đổi** → sinh version SCD2 hàng loạt → history giả và bảng snapshot phình |

> **Câu chốt:** *"`full-refresh` không phải thao tác re-run, nó là **sự kiện ghi lại toàn bộ dữ liệu** — nó phá Time Travel window, phá stream offset và tạo history giả. Tôi chỉ cho phép nó trên bảng nhỏ hoặc trong cửa sổ bảo trì có người trực."*

### 1.4 Time Travel, offset của Stream, và cái chết tên `STALE`

**Time Travel — cơ chế và hai tham số quyết định tiền.**

- `DATA_RETENTION_TIME_IN_DAYS`: **0–90** ở Enterprise (0–1 ở Standard); transient/temp table 0–1; đặt `0` = tắt Time Travel.
- Hết Time Travel là **Fail-safe 7 ngày**: không query được, không tắt được, chỉ Snowflake Support khôi phục → storage **không thể về 0 ngay** sau khi xoá bảng.
- Truy vấn: `AT(TIMESTAMP => ...)`, `AT(OFFSET => -3600)`, `BEFORE(STATEMENT => '<query_id>')`, `UNDROP TABLE`, `CREATE TABLE ... CLONE ... AT(...)` (zero-copy, nhưng bắt đầu tốn storage khi một trong hai bên thay đổi).
- **`MAX_DATA_EXTENSION_TIME_IN_DAYS`** (object parameter, mặc định **14**): khi có object *cần* dữ liệu cũ hơn (stream, hoặc `CHANGES`), Snowflake **tự kéo dài** retention tới mức này. Bảng RAW 2 TB/ngày có thể giữ tới 14 ngày phiên bản mà không ai bật gì → Mochi đặt `7` cho các bảng RAW lớn.
- Bài tính storage: 2 TB/ngày × 3 ngày retention ≈ 6 TB bản sao ≈ **$138/tháng** (giá $23/TB-tháng). Rẻ hơn compute rất nhiều — nhưng chỉ khi stream được consume đều.

**Stream không phải hàng đợi — nó là con trỏ.** `SELECT * FROM stream` = diff giữa `begin_version` (lần consume cuối) và `table_version` hiện tại, sinh delta bằng cách **scan micro-partition chênh lệch**. Vì vậy stream chỉ rẻ khi delta nhỏ, và **stream chưa consume buộc Snowflake không được prune Time Travel của bảng nguồn**.

| Điều kiện làm stream `STALE` | Cơ chế bên dưới | Cách phòng |
|---|---|---|
| Cửa sổ retention trôi qua mốc `begin_version` | Version chứa offset đã bị xoá | `SHOW STREAMS` → `stale_after`; alert khi `stale_after < now() + 24h` |
| `TRUNCATE TABLE` trên nguồn (standard stream) | Offset trỏ vào version không còn tồn tại | Cấm truncate bảng có stream; dùng `DELETE ... WHERE` rồi load lại |
| `CREATE OR REPLACE TABLE` / drop rồi tạo lại | Object mới, version reset | Migration phải `ALTER TABLE` thay vì replace |
| `DATA_RETENTION_TIME_IN_DAYS = 0` | Không có version để đọc | Giữ ≥ 1 trên mọi bảng có stream |
| Không consume quá `retention + MAX_DATA_EXTENSION` | Hết cả cửa sổ mở rộng | Monitor "không có SUCCEEDED nào trong N giờ" |

> **Ghi chú tinh tế:** `append_only = true` bỏ qua DELETE/TRUNCATE → truncate **không** làm stale, nhưng cũng **không thấy** việc xoá. Chỉ dùng cho event log thật (không bao giờ update/xoá), không dùng cho master data.

```sql
-- giám sát: stream nào sắp chết, và còn bao lâu
show streams in schema RAW.PUBLIC;
-- cột cần đọc: stale | stale_after | table_version | invalid_reason
select "name", "stale", "stale_after",
       datediff('hour', current_timestamp(), "stale_after") as hours_left
from table(result_scan(last_query_id()));
```

**Task: `allow_overlapping_execution = false` không phải nice-to-have.**

- Task tạo ra ở trạng thái **`SUSPENDED`** — không chạy, không lỗi, không ai biết. `terraform apply` xanh không có nghĩa task đang chạy.
- `WHEN SYSTEM$STREAM_HAS_DATA(...)` chỉ **đọc offset** (metadata, 0 credit). Nếu 2 run overlap, cả hai cùng thấy `TRUE` và cùng consume một delta → MERGE idempotent cứu dữ liệu, nhưng bạn mất khả năng phân biệt "không có data" với "đang chạy".
- `false`: run tới khi run trước chưa xong bị **`SKIPPED`** → mất slot đó, delta vẫn nằm trong stream → **không mất data, chỉ tăng latency**. Đây là trade-off đúng: thà trễ còn hơn chạy chồng.
- `suspend_task_after_num_failures = 3`: tự suspend sau 3 fail liên tiếp = **tự tắt pipeline** (mặc định `0` = không bao giờ tự suspend).
- **Resume root không resume task con.** `ALTER TASK ... RESUME` chỉ bật đúng task đó; bật cả DAG phải gọi `SELECT SYSTEM$TASK_DEPENDENTS_ENABLE('CURATED.PUBLIC.T_ROOT_ORDERS')`. Thiếu bước này: root `SUCCEEDED`, con vẫn `SUSPENDED`, downstream trắng — **không một dòng lỗi**.
- `TASK_HISTORY` có 6 state: `SCHEDULED`, `EXECUTING`, `SUCCEEDED`, `FAILED`, `CANCELLED`, `SKIPPED`. `SKIPPED` có **2 nguyên nhân** (WHEN false, hoặc bị chặn overlap) → đừng alert "có SKIPPED", hãy alert **"không có SUCCEEDED nào trong N giờ"**.

```sql
-- alert đúng: im lặng, không phải lỗi
select name,
       count_if(state = 'SUCCEEDED') as n_ok,
       count_if(state = 'FAILED')    as n_failed
from table(information_schema.task_history(
      scheduled_time_range_start => dateadd('hour', -3, current_timestamp())))
group by 1
having n_ok = 0;   -- task có chạy nhưng không lần nào SUCCEEDED = silent failure
```

### 1.5 Ranh giới Stream+Task / dbt snapshot / Dynamic Table

Ba thứ này thường bị đem ra so sánh như thể thay thế nhau. Chúng giải **ba bài toán khác nhau**; câu hỏi đúng là: *"tôi cần trạng thái hiện tại, lịch sử thay đổi, hay một định nghĩa khai báo?"*

| | **Stream + Task** | **dbt snapshot** | **Dynamic Table** |
|---|---|---|---|
| Bản chất | offset + SQL chạy theo lịch/`WHEN` | MERGE do dbt sinh + cột SCD2 | `SELECT` khai báo, Snowflake tự refresh |
| Output | trạng thái **hiện tại** (+ soft delete) | **lịch sử** theo khoảng hiệu lực | bảng dẫn xuất = kết quả của SELECT |
| Ghi bằng DML | Có (`MERGE`, procedure) | Có, nhưng chỉ qua dbt | **Không** (chỉ refresh) |
| Xoá | tuỳ logic: hard/soft delete | chỉ thấy nếu `invalidate_hard_deletes` | tự lan theo SELECT |
| Latency | schedule/`WHEN` (giây → phút) | theo DAG (thường 1 lần/ngày) | `TARGET_LAG` ≥ **1 phút** |
| Cost driver | **số lần warehouse resume** | scan source + MERGE bảng snapshot | warehouse refresh + INCREMENTAL vs FULL |
| Failure mode | task `SUSPENDED`, stream `STALE` | chạy chồng, history giả | FULL âm thầm, DT bị suspend |

**Stream + Task — "trạng thái đúng, có kiểm soát".** Dùng khi cần xử lý thứ tự (`I`/`U`/`D`), soft delete, side effect (ghi `ops.alert_queue`, gọi API), latency < 1 phút, hoặc logic không diễn đạt được bằng một `SELECT` (ví dụ gộp 11 bảng trong một procedure để giảm số lần resume). Cái giá: **bạn own sức khoẻ offset** — stale, overlap, resume, monitor. Mỗi bảng là một object phải quản. Pattern MERGE + `QUALIFY ROW_NUMBER()` đã trình bày ở [chủ đề 1](01-snowflake-streams-tasks-dynamic-tables.md).

**dbt snapshot — "đã từng là gì".** SCD2 với `dbt_scd_id`, `dbt_updated_at`, `dbt_valid_from`, `dbt_valid_to` (một số version có thêm `dbt_valid_to_current` / `dbt_is_current`). Hai strategy khác nhau về **bản chất chi phí**:

| Strategy | Cách phát hiện thay đổi | Rẻ/Đắt | Sai khi nào |
|---|---|---|---|
| `timestamp` | so `updated_at` với `dbt_valid_from` | Rẻ (một cột) | Nguồn **backdate** hoặc update không đổi `updated_at` → **mất version** |
| `check` | so giá trị các `check_cols` | Đắt (scan + so toàn bộ cột) | Không sai về logic, nhưng đắt và nhạy với NULL/whitespace |

Mochi: **8 bảng SCD2 lõi dùng `strategy: check`** vì DMS + app-level backdate (POS offline đồng bộ muộn) làm `updated_at` không đáng tin; 30 snapshot còn lại dùng `timestamp`. Bẫy: snapshot **không incremental** — mỗi run scan toàn bộ source; và source phải đã được dedupe (1 dòng/key) trước khi snapshot, nếu không bạn ghi history cho cả bản ghi trùng.

**Dynamic Table — "khai báo, không vận hành".** Dùng cho mart aggregate không cần history: 6 DT tầng mart ở Mochi.

```sql
create or replace dynamic table analytics.mart_daily_revenue
  target_lag   = '10 minutes'       -- cam kết freshness TỐI ĐA, không phải lịch chạy
  refresh_mode = AUTO               -- Snowflake chọn INCREMENTAL nếu query hỗ trợ
  initialize   = ON_CREATE
  warehouse    = TRANSFORM_M
as select order_date, channel, sum(net_amount) as net_revenue
   from analytics.fct_order_lines group by 1, 2;
```

Ba bẫy cơ chế:

1. **`TARGET_LAG` là trần freshness, không phải SLA nền.** Với `TARGET_LAG = DOWNSTREAM` (hoặc khi không ai query), DT có thể **không refresh** trong nhiều giờ — nó chỉ refresh khi có nhu cầu. Nếu báo cáo Finance cần số mới lúc 07:00, phải đặt lag theo thời gian và kiểm tra `data_timestamp`, đừng tin "đã khai báo lag 10 phút".
2. **`refresh_action = FULL` là hoá đơn ẩn.** Join/window/`QUALIFY` phức tạp → mỗi lần refresh đọc lại toàn bộ (2 TB). Kiểm tra `snowflake.account_usage.dynamic_table_refresh_history`.
3. **DT cũng có thể `SUSPENDED`** sau nhiều lần refresh fail (`SHOW DYNAMIC TABLES` → `scheduling_state`), và nó **không** gửi cảnh báo. Lại là silent failure — phải đưa `scheduling_state`/`data_timestamp` vào cùng dashboard với `TASK_HISTORY`.

**Không dùng DT khi:** cần SCD2/history · cần soft delete hoặc MERGE vào bảng có sẵn · cần side effect · cần latency < 1 phút · cần kiểm soát chính xác thứ tự chạy giữa các bảng.

| Yêu cầu nghiệp vụ | Chọn | Vì sao |
|---|---|---|
| Trạng thái đơn hàng hiện tại, soft delete, 5 phút | **Stream + Task** | Cần `I/U/D`, MERGE, kiểm soát thứ tự |
| "Khách hàng này thuộc segment nào vào tháng 3?" | **dbt snapshot** (`check`) | Cần khoảng hiệu lực, nguồn có backdate |
| Doanh thu theo ngày/kênh, freshness 10 phút, không history | **Dynamic Table** | Declarative, ít code, aggregate đơn giản |
| Việc vắt qua AWS (DMS → Glue → dbt) | **MWAA** | Task/DT không gọi được service AWS |
| < 60 giây end-to-end | **Snowpipe Streaming** hoặc bỏ Snowflake khỏi lane | DT/Task đều có sàn ~1 phút |

---

## PHẦN 2 — AWS INGESTION, STREAMING & ORCHESTRATION

Hai đường vào warehouse không phải để "kiến trúc cho đẹp" — chúng khác nhau ở **đặc tính dữ liệu**:

| | Batch (RDS → DMS) | Event (Kinesis) |
|---|---|---|
| Có UPDATE/DELETE? | **Có** → cần CDC | Không (append-only) |
| Yêu cầu chính | snapshot nhất quán, thứ tự theo bảng | throughput, độ trễ thấp |
| Đường đi | DMS `full-load-and-cdc` → S3 → Glue → Snowpipe | Kinesis → Firehose → S3 → Snowpipe |
| Latency | **25–40 phút** | p50 **2'20**, p95 **4'** |
| Replay | file trên S3 (3 ngày) | Kinesis retention 24h **+** file S3 |

> Chọn sai lane là lỗi kiến trúc đắt nhất: dùng Kinesis cho bảng master data thì mất UPDATE/DELETE; dùng DMS cho clickstream 5.000 evt/s thì replication instance chết vì IO.

### 2.1 RDS Postgres + AWS DMS — đọc WAL, không đọc bảng

**Cơ chế.** DMS **không** chạy `SELECT ... WHERE updated_at > ...` định kỳ. Nó dùng **logical decoding** của Postgres: RDS ghi WAL → một **replication slot** xuất luồng thay đổi theo thứ tự commit → DMS đọc slot → ghi file ra S3. Đây là lý do DMS bắt được cả `DELETE` và cả update không đổi `updated_at`.

Điều kiện bắt buộc ở RDS — **90% lý do "DMS không bắt được thay đổi"** nằm ở đây:

- `rds.logical_replication = 1` trong parameter group (**static** → phải **reboot** instance).
- `wal_level = logical`, `max_replication_slots >= số replication task` (Mochi: 3 task → ≥ 3 slot), `max_wal_senders` đủ.
- Plugin: `pglogical` (khuyến nghị cho RDS PG 10+) hoặc `test_decoding`.
- User của DMS có quyền đọc + `rds_replication`.

**`full-load-and-cdc` = 2 pha, và hai pha có bẫy khác nhau:**

1. **Full load** — DMS `SELECT` từng bảng, chạy song song theo `MaxFullLoadSubTasks` (mặc định **8**), ghi CSV dưới `fullLoadPath`. Bẫy: 8 luồng đọc đồng thời trên RDS production = IO bão hoà, làm chậm cả POS. Mochi trỏ DMS vào **read replica**, và hạ subtasks trong giờ cao điểm.
2. **CDC** — từ LSN bắt đầu, đọc slot, gom thay đổi theo **micro-batch** rồi flush ra S3 (không ghi từng dòng, vì 1 file/dòng thì Snowpipe phá sản — xem 2.2).

**Cơ chế gom micro-batch ra S3 — tham số quyết định latency:**

| Tham số | Ý nghĩa | Giá trị thực dụng |
|---|---|---|
| `ChangeProcessingDumpBatchSize` | Gom thay đổi tới ngưỡng byte thì ghi file | ~5 MB |
| `CdcMaxBatchInterval` | Thời gian giữ batch tối đa trước khi flush | 60 giây |
| `CdcMinFileSize` | File nhỏ hơn ngưỡng này thì chưa ghi | hạ xuống (~32 MB) để giảm latency |
| `TimestampColumnName` | Thêm cột timestamp của DMS vào file | nên bật — dùng làm tie-break khi dedupe |

File ra đời khi **một trong hai** ngưỡng bị chạm ⇒ "DMS real-time" là cách nói sai. Latency thật = thời gian gom + thời gian Glue + thời gian Snowpipe.

**`I`/`U`/`D` — file CDC là *after-image*, không phải before-image:**

| Op | Nội dung trong file | Cách xử lý đúng ở tầng transform |
|---|---|---|
| `I` | Toàn bộ cột của dòng mới | Upsert (MERGE) |
| `U` | Toàn bộ cột **sau** update (không có giá trị cũ) | Upsert, `updated_at >=` để chống ghi đè ngược |
| `D` | **Chỉ khoá + `Op`** (mặc định không có value) | Coi là **tombstone** → `is_deleted = true` |

→ Hệ quả thiết kế: nếu business hỏi *"đơn này trước khi xoá có giá trị bao nhiêu"*, câu trả lời **không** nằm trong file CDC. Nó nằm ở snapshot SCD2. Đừng bật before-image "cho chắc" — nó làm tăng log read và kích thước file cho một nhu cầu chỉ 8 bảng cần.

**Bẫy 1 — dữ liệu đến muộn (offline POS / backdate).** Đây là bẫy đắt nhất của dự án, và nó **không** phải lỗi của DMS.

Cơ chế: cửa hàng mất mạng → POS ghi local → 22h đồng bộ lên RDS. Bản ghi mang `business_date` = hôm qua, có khi `updated_at` cũng bị app **backdate**. DMS trung thực: nó ghi đúng thứ đã commit, chỉ là commit xảy ra muộn. Độ trễ p99.9 đo được của Mochi: **51 giờ**.

| Hệ quả nếu làm sai | Cái gì hỏng | Cách đúng |
|---|---|---|
| Incremental theo `updated_at` | Bản ghi đến muộn bị **bỏ vĩnh viễn** | Watermark theo `_loaded_at` (do ingestion sinh) + **lookback 3 ngày** |
| SCD2 `strategy: timestamp` | Không sinh version vì `updated_at` cũ hơn `dbt_valid_from` | `strategy: check` cho 8 bảng lõi |
| Finance đã publish "số hôm qua" | Số bị thay đổi mà không ai thông báo | Bảng **restatement** + version publish + thông báo khi số đổi |

> **Câu chốt:** *"Trong hệ có POS offline, `updated_at` là **ý định của ứng dụng**, còn `_loaded_at` là **sự thật của đường ống**. Tôi dùng cái thứ hai để quyết định đọc gì, và cái thứ nhất để quyết định ghi gì."*

**Bẫy 2 — DDL không được replicate, và CSV load theo vị trí.** Thêm một cột ở Postgres: DMS với S3 target ghi thêm cột vào **cuối** file. Nếu `COPY INTO` load theo **vị trí** và bảng đích chưa có cột đó → lệch cột, dữ liệu vào sai chỗ mà **không có lỗi nào**. Fix: Parquet + `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE`, và mọi `ADD COLUMN` phải đi qua migration có review (Snowflake `ALTER TABLE ADD COLUMN` + cập nhật Glue Catalog schema).

**Bẫy 3 — bảng không có PK.** DMS dùng PK để nhận diện dòng; không PK → coi **toàn bộ cột** là key → `U` thành `D`+`I` khi có cột đổi, và tombstone không xác định. Nhóm này tôi không CDC: chạy full-load theo lịch.

**Bẫy 4 — duplicate khi restart task.** CDC là **at-least-once**: task restart từ checkpoint → phát lại một đoạn. Không có exactly-once ở đây. Downstream phải dedupe (`QUALIFY ROW_NUMBER()` + tie-break `_seq`/timestamp). Đo được: **0,1–0,3%** dòng lặp sau mỗi lần restart.

**Bẫy 5 — replication slot giữ WAL = RDS đầy đĩa.** Bẫy "3 giờ sáng" kinh điển: ai đó stop DMS task → slot **vẫn giữ WAL** → `pg_wal` phình → RDS hết dung lượng → **POS không ghi được nữa**. Đây là sự cố do *pipeline* gây ra cho *hệ giao dịch*, không phải ngược lại.

| Monitor | Ngưỡng | Ý nghĩa |
|---|---|---|
| `pg_replication_slots.confirmed_flush_lsn` vs `pg_current_wal_lsn()` | tăng liên tục | DMS không consume → WAL tích |
| `FreeStorageSpace` (CloudWatch) | alarm ở 20% | Còn ~1 giờ để xử lý |
| `CDCLatencySource` / `CDCLatencyTarget` | > 5 phút | DMS tụt lại so với nguồn |
| `FreeableMemory` của replication instance | thấp | Nguy cơ task chết rồi không tự phục hồi |

Runbook: **stop DMS thì phải drop slot** (hoặc chấp nhận full-load lại). `max_slot_wal_keep_size` (PG 13+) là hàng rào cuối: slot tự vô hiệu thay vì ăn hết đĩa — đổi lại DMS mất offset và phải full-load.

### 2.2 Amazon S3 + SQS — raw zone, replay buffer, và vì sao `AUTO_INGEST` không phải tuỳ chọn

**S3 làm 3 việc, không phải 1:** raw zone · **replay buffer** · chỗ chứa artifact.

| Prefix | Ai ghi | Vì sao tồn tại | Vòng đời |
|---|---|---|---|
| `batch/dt=/hour=/` | DMS (CSV) | Replay buffer #1 — file gốc trước transform | 3 ngày |
| `batch_parquet/dt=/hour=/` | Glue | Replay buffer #2 + nguồn load tối ưu cho Snowpipe | 30 ngày |
| `events/dt=/hour=/` | Firehose | Replay buffer #3 (Parquet, dynamic partition) | 30 ngày |
| `partner/` | SFTP → S3 | file đối tác, lịch riêng | theo hợp đồng |

Bucket `mochi-raw`: versioning on, SSE-KMS, Block Public Access, lifecycle expire, bucket policy chỉ cho 3 role (DMS / Firehose / Snowflake storage integration). Nguyên tắc: **không bao giờ ghi đè cùng tên** — ghi đè là mất replay.

**Vì sao phải có chặng S3 (câu hỏi phỏng vấn rất hay).** DMS ghi **trực tiếp** vào Snowflake nghe gọn hơn, nhưng:

1. Một lỗi schema ở nguồn sẽ chặn cả đường vào warehouse — không có chỗ nào sửa.
2. Không replay được khi transform sai: RAW sai → phải xin export lại từ nguồn, mà nguồn đã đổi.
3. S3 ~$0,023/GB-tháng, rẻ hơn Snowflake storage ($23/TB-tháng **+ Time Travel**).

Giá phải trả: **+~80 giây latency** và thêm 2 chỗ để debug lúc 2 giờ sáng. Nếu SLA là 30 giây thì bỏ chặng này (Snowpipe Streaming) — nhưng SLA thật của Mochi là 5 phút, nên giữ.

#### SQS + Snowpipe `AUTO_INGEST` — cơ chế 3 bước

1. Pipe `AUTO_INGEST = TRUE` khi tạo sẽ **sinh một SQS queue do Snowflake sở hữu**; ARN nằm trong `SYSTEM$PIPE_STATUS` (`notificationChannelName`).
2. Bạn cấu hình **S3 bucket notification** `s3:ObjectCreated:*` (kèm prefix/suffix filter) trỏ vào ARN đó.
3. Mỗi object mới → 1 message SQS → Snowpipe đọc message và chạy `COPY INTO` cho **đúng file đó**.

Điểm cốt lõi: pipe **không LIST bucket**. Nó chỉ xử lý message — đó là lý do hệ scale được.

| | `AUTO_INGEST = TRUE` (SQS) | `AUTO_INGEST = FALSE` (`LIST`) |
|---|---|---|
| Cơ chế | Event-driven, 1 file/message | Pipe tự LIST stage theo interval |
| Chi phí metadata | 1 call/file | LIST toàn prefix mỗi lần — O(n) |
| Rủi ro | Mất notification nếu channel sai | **Bỏ sót file** upload đúng lúc đang LIST |
| Recovery | `ALTER PIPE ... REFRESH` | Tự LIST lại (chậm, tốn) |

**SQS còn là buffer chịu tải**, không chỉ là notification: traffic peak (Black Friday) làm notification dồn; SQS giữ message (retention mặc định **4 ngày**, max 14) trong khi Snowpipe consume chậm hơn. Đây là backpressure tự nhiên — thứ mà `COPY` theo lịch không có.

**5 bẫy Snowpipe phải thuộc:**

1. **File nhỏ = tiền to.** Mỗi file load có mức tối thiểu **60 giây** compute. 1.440 file/ngày × 60s = 86.400s = 24 giờ serverless ≈ **1.080 credit/tháng (~$3.240)**. Gom file (DMS batch lớn hơn, Firehose buffer lớn hơn) 1.440 → 600 file/ngày cắt gần 60% chi phí này. Target thực dụng: **100–250 MB nén/file** cho load lớn.
2. **`PIPE_NOTIFICATION_CHANNEL` sai = pipe im lặng.** `SYSTEM$PIPE_STATUS` trả `executionState`, `pendingFileCount`, `notificationChannelName`. `pendingFileCount` tăng đơn điệu = channel hỏng, **không phải** "chưa có file".
3. **Trùng tên file = mất data.** Snowflake nhớ (tên + checksum) file đã load trong **64 ngày**; cùng tên → **skip**. Writer ghi đè cùng tên với nội dung mới ⇒ dữ liệu mới **không bao giờ vào** mà không có lỗi.
4. **`ON_ERROR`:** `SKIP_FILE` (bỏ file lỗi, chạy tiếp — nguy hiểm vì im lặng) · `ABORT_STATEMENT` (dừng đúng file đó, giữ lại để xử lý) · `CONTINUE` (nạp phần đúng — chỉ dùng cho landing thô). Tầng RAW tôi dùng `ABORT_STATEMENT` + alarm trên `COPY_HISTORY` có error; không bao giờ `SKIP_FILE` mà không alert.
5. **Kiểm tra trước khi bật:** `COPY INTO ... VALIDATION_MODE = RETURN_ERRORS` (hoặc `RETURN_<n>_ROWS`) để thấy lỗi parse/typing mà không nạp.

### 2.3 AWS Glue (Spark) — tiền nằm ở thời gian **spin-up**, không ở dữ liệu

**Cơ chế tính tiền.** Glue bill theo **DPU-giờ** ($0,44/DPU-giờ), và DPU gắn với worker type:

| Worker | vCPU / RAM | DPU | $/giờ cho 10 worker |
|---|---|---|---|
| G.1X | 4 / 16 GB | 1 | $4,40 |
| **G.2X** (Mochi dùng) | 8 / 32 GB | 2 | **$8,80** (20 DPU) |

Một run 6 phút với 10 × G.2X ≈ **$0,88** — nhưng **3–4 phút đầu là khởi động**: cấp DPU, tải script + wheel, khởi tạo Spark context, đọc Glue Data Catalog, lấy executor. Trong khoảng đó **không một dòng dữ liệu nào được xử lý**, và bạn vẫn trả tiền.

> Hệ quả trực tiếp: **không thể chạy Glue mỗi 5 phút.** Spin-up 3 phút + xử lý 6 phút = 9 phút > interval 5 phút → job chồng nhau hoặc trễ vĩnh viễn, và tiền tăng tuyến tính theo số lần chạy chứ không theo dữ liệu. Mochi chạy theo bookmark liên tục trong ngày với interval đủ lớn (batch gom theo `dt=/hour=`), còn việc cần latency giây thì để đường Kinesis lo.

**Glue Job Bookmark — cơ chế thật, và nó *không* phải dedupe.**

Bookmark là **state do Glue service giữ**, gắn với **tên job** (và version job), ghi lại **file/partition/table đã đọc**. Lần chạy sau, Glue so danh sách nguồn với state và **chỉ đọc phần mới**. Nó là **incremental read**, không phải "lọc bản ghi trùng":

| Bookmark làm | Bookmark **không** làm |
|---|---|
| Bỏ qua file/partition đã xử lý | Không phát hiện 2 dòng trùng **trong** một file |
| Giảm 96 phút đọc lại → **6 phút** (case Mochi) | Không chống được ghi trùng khi job ghi 2 lần vào cùng partition |
| Theo dõi theo tên job | Không tự chuyển khi bạn đổi tên job |

**5 bẫy bookmark (mỗi cái đều đã có người trả tiền):**

1. **Đổi tên job / tạo job mới từ cùng script = bookmark mới** → đọc lại **toàn bộ** lịch sử. Bookmark là state theo tên, không theo logic.
2. **`--job-bookmark-option` là config trong Terraform nhưng hành vi là state.** Một PR "hotfix" đổi sang `job-bookmark-disable` rồi quên revert → 3 đêm reprocess 3 ngày = **$800** + 3 ngày dữ liệu trùng (sự cố của tôi). Fix: `validation` block khoá biến + override chỉ cho **1 run**.
3. **Quên `job.commit()`** khi tự viết code (không dùng `write_dynamic_frame`): bookmark **không bao giờ tiến** → mỗi run đọc lại từ đầu, và không có lỗi nào báo.
4. **Mất lineage do transformation.** Đọc/ghi qua DynamicFrame thì Glue theo dõi được; chèn `spark.sql(...)`, `toDF()`, hoặc đọc bằng Spark reader thuần có thể làm Glue **không suy ra** được quan hệ nguồn–đích → bookmark vô hiệu. Nếu cần chắc, dùng `push_down_predicate` + partition.
5. **File bị ghi đè cùng tên.** Bookmark so theo đường dẫn + thời gian: ghi đè cùng tên với mtime mới → **đọc lại** (trùng); mtime cũ hơn → **bỏ qua** (mất data). Writer phải sinh tên unique.

**4 bẫy vận hành khác:**

- **Small files.** Mỗi task ghi một file → 200 partition × 10 task = 2.000 file nhỏ, mỗi file lại là một lần Snowpipe 60 giây. `repartition`/`coalesce` để ~100–250 MB nén/file là tối ưu **kép** (Glue + Snowpipe).
- **Partition pruning phải nằm ở đường đọc.** `push_down_predicate = "dt >= '...'"` chỉ hiệu quả nếu dữ liệu nằm đúng layout `dt=`; còn `catalogPartitionPredicate` đẩy filter vào catalog (nhanh hơn khi có nhiều partition).
- **Glue Catalog schema là hợp đồng với Firehose Parquet conversion.** Đổi schema ở Lambda mà không update Catalog → file Parquet lỗi rơi vào `error_output_prefix`, im lặng.
- **Ghi không idempotent.** S3 không có atomic rename; job chết giữa chừng để lại partition dở. Vì vậy dedupe/idempotency phải nằm ở **tầng SQL** (`QUALIFY`/`MERGE`), không ở Glue.

### 2.4 Kinesis Data Streams → Firehose → Lambda — ba tầng, ba loại giới hạn

#### KDS: shard là đơn vị throughput **cứng**

| Hướng | Giới hạn / shard |
|---|---|
| Write | **1 MB/s** hoặc **1.000 records/s** (cái nào chạm trước) |
| Read (shared) | **2 MB/s** + tối đa **5 `GetRecords`/s** — **chia cho tất cả consumer** |
| Read (EFO) | **2 MB/s riêng** cho mỗi consumer, push HTTP/2 |
| Retention | 24h mặc định, tối đa 365 ngày |

Bài tính của Mochi: 5.000 evt/s × 1 KB = 5 MB/s và 5.000 rec/s → `max(5/1, 5000/1000) = 5` shard. Nhưng **records/s mới là ràng buộc**, không phải MB/s — đây là chỗ nhiều người tính sai. Provision **12 shard** = 2,4× headroom cho peak, sau sự cố nâng lên **24**.

**Partition key: `MD5(key)` → số 128-bit → map vào dải `HashKeyRange` của shard**, không phải `hash % n`. Hệ quả: reshard đổi mapping, và **thứ tự theo key không được bảo đảm xuyên reshard**. Chọn key phải trả lời 2 câu cùng lúc: *có cần ordering theo key không?* và *key có phân bố đều không?*

```python
put_events(partition_key=event["store_type"])   # SAI: 4 giá trị → dồn vài shard
put_events(partition_key=event["store_id"])     # SAI: 900 giá trị nhưng 3 mega-store = 45% traffic
put_events(partition_key=event["order_id"])     # ĐÚNG: ~7M giá trị/ngày, phân bố đều, không cần ordering
```

Sự cố thật: key `store_id` → một shard nhận **1.480 rec/s** (vượt cả 1.000 rec/s và 1 MB/s) → `ProvisionedThroughputExceededException` → producer bỏ record sau 3 lần retry → **842.000 event mất trong 3 giờ**. Không có alarm trên `WriteProvisionedThroughputExceeded` và `FailedRecordCount` — dashboard vẫn xanh vì `StreamStatus = ACTIVE`.

**Đọc: shared throughput là bẫy im lặng.** 2 MB/s **chia cho tất cả consumer**: 3 consumer (Firehose, Lambda alert, KCL backfill) → mỗi cái ~0,67 MB/s, và `GetRecords` bị throttle khi 3 consumer poll đồng thời. **Enhanced Fan-Out** cấp 2 MB/s **riêng** mỗi consumer, push qua `SubscribeToShard`, latency **~70 ms** thay vì poll 200 ms–1 s, và không chiếm hạn mức của Firehose. Giá: ~$0,015/consumer-shard-giờ → 12 shard ≈ **$131/tháng** — rẻ hơn rất nhiều so với 842.000 event.

#### Firehose: thứ tự xử lý **không** tuỳ ý

```text
Kinesis (hoặc Direct PUT)
   │  buffer: 60s HOẶC 5 MB  (flush khi chạm MỘT trong hai)
   ▼
Lambda transform (đồng bộ, batch ~1 MB)   ← parse / enrich / lọc nhẹ
   ▼                                       (gắn partitionKeys vào metadata)
Dynamic Partitioning  !{partitionKeyFromQuery:dt}/hour=!{...}
   ▼
Native Parquet conversion  (cần schema trong Glue Data Catalog)
   ▼
S3 s3://mochi-raw/events/dt=.../hour=.../
```

**Vì sao đúng thứ tự này** (câu hỏi phân biệt người hiểu và người đọc docs):

1. **Lambda trước** vì partition key phải được **tính từ nội dung record** (ví dụ `dt` từ `event_time`), và Firehose chỉ nhận key đó qua `metadata.partitionKeys` do Lambda trả về (hoặc qua `MetadataExtraction` JSON path nếu không transform).
2. **Dynamic Partitioning trước Parquet conversion** vì đường dẫn partition là **metadata của object**, không phải nội dung file. Đổi thứ tự không làm file sai, nhưng buộc Lambda phải parse Parquet — đắt và dễ timeout.
3. **Parquet conversion sau cùng** vì nó dựa trên **schema cuối** (sau Lambda) trong Glue Catalog. Schema lệch → file lỗi vào `error_output_prefix`, **không có alert** trừ khi bạn tự đặt alarm trên `DeliveryToS3.DataFreshness`/`Success`.

| Bẫy Firehose | Cơ chế | Hậu quả |
|---|---|---|
| Lambda trả `Dropped` | Record bị bỏ **vĩnh viễn** | Mất data; luôn map lỗi parse → `ProcessingFailed` để vào error prefix |
| `buffering_interval = 60` ⇒ "latency 60s" | Còn Lambda + PUT | Chặng Firehose→S3 đo thật: p50 **14 s**, p95 **48 s** *sau khi* flush; cộng buffer 60s + Snowpipe ⇒ p95 end-to-end **4 phút** |
| `!{partitionKeyFromQuery:dt}` gõ sai | Prefix thành chuỗi literal | File nằm ngoài prefix pipe theo dõi → **không vào Snowflake**, không lỗi |
| Retry của Firehose | At-least-once | Đo được **0,3%** dòng trùng → phải dedupe bằng `event_id` |
| File 1 MB | Mỗi file = 1 PUT + 1 lần Snowpipe 60s | Tăng buffer để file ~100 MB nén |

#### Lambda: hợp đồng, không phải "function bình thường"

Firehose gọi Lambda **đồng bộ**, batch ~1 MB, và bắt buộc trả về đúng cấu trúc:

```python
def lambda_handler(event, context):
    out = []
    for rec in event["records"]:
        try:
            payload = json.loads(base64.b64decode(rec["data"]))
            enriched = enrich(payload)          # parse + enrich + lọc nhẹ
            out.append({
                "recordId": rec["recordId"],
                "result": "Ok",
                "data": base64.b64encode(json.dumps(enriched).encode()).decode(),
                "metadata": {"partitionKeys": {           # cho Dynamic Partitioning
                    "dt": enriched["event_time"][:10],
                    "hour": enriched["event_time"][11:13],
                }},
            })
        except Exception:
            # KHÔNG dùng "Dropped" — Dropped là mất vĩnh viễn
            out.append({"recordId": rec["recordId"], "result": "ProcessingFailed", "data": rec["data"]})
    return {"records": out}
```

Giới hạn cần nhớ: timeout ≤ 5 phút (Firehose), payload đồng bộ ≤ 6 MB, cold start cộng thẳng vào latency, và **Lambda không phải nơi join/aggregate** — nó chỉ có 1 batch ~1 MB trong tay, không thấy record trước đó.

> **Khi nào bỏ Firehose:** SLA < 1 phút → **Snowpipe Streaming** (ghi trực tiếp vào bảng, ~5 giây, đổi lại mất replay buffer và phải tự chạy service). Mochi đã đề xuất và **bị từ chối** vì SLA thật là 5 phút — quyết định đúng, nhưng phải nói ra được điều kiện đảo ngược.

### 2.5 MWAA + Terraform + Governance — nơi "đúng" và "đã triển khai" khác nhau

#### Airflow: một nguồn sự thật về thời gian

Mochi có **3 đồng hồ**: MWAA DAG (`mochi_batch_daily` 01:00), Snowflake Task (event-driven `WHEN`), Dynamic Table (`TARGET_LAG`). Để cả 3 time-driven là tự tạo "2 nguồn sự thật về thời gian" — mỗi đêm 2–3 thứ đánh nhau và không ai biết cái nào chạy trước.

| Đồng hồ | Own cái gì | **Không** được làm |
|---|---|---|
| **MWAA** | giờ chạy batch xuyên hệ thống: DMS → Glue → dbt → publish | Không trigger một Task đang có `schedule` riêng |
| **Snowflake Task** | event-driven trong warehouse (`WHEN SYSTEM$STREAM_HAS_DATA`) | Không đặt `schedule` trùng giờ batch |
| **Dynamic Table** | tự refresh theo `TARGET_LAG` | Không "chờ" bằng `sleep` trong Airflow |
| **Glue** | do DAG gọi (hoặc chạy theo bookmark) | Không có cron riêng chạy song song với DAG |

**`mode="reschedule"` — khác biệt là tiền worker, không phải cú pháp:**

```python
wait_dms = PythonSensor(
    task_id="wait_dms_watermark",
    python_callable=dms_task_is_done,
    op_kwargs={"task_arn": DMS_TASK_ARN},
    poke_interval=60,
    timeout=60 * 30,                 # 30 phút → fail, không chờ vô hạn
    mode="reschedule",               # nhả worker slot giữa các lần poke
    retries=2,
    retry_delay=timedelta(minutes=5),
)
```

- `mode="poke"` (mặc định): worker **giữ slot** suốt 30 phút chờ → MWAA scale thêm worker → tiền thật.
- `mode="reschedule"`: nhả slot giữa các poke (`up_for_reschedule`), không chiếm concurrency.
- `timeout=1800` + `retries=2`/`retry_delay=5'` ⇒ Finance nhận alert **"số chưa sẵn sàng"**, không nhận số sai. Đây là quyết định thiết kế, không phải may mắn.
- `max_active_runs=1` (tương đương `allow_overlapping_execution = false`), `catchup=False`, `dagrun_timeout`.

> **Bẫy silent-failure của Airflow:** `SQLExecuteQueryOperator` gọi `EXECUTE TASK` trả về **ngay** khi task được enqueue → DAG xanh trong khi Snowflake chưa merge xong. Phải sensor trên `TASK_HISTORY` (`GRAPH_RUN_GROUP_ID`) hoặc chấp nhận "DAG xanh ≠ data xong".

**MWAA có đắt không:** `mw1.small` ~$0,49/giờ ≈ **$358/tháng chạy 24/7** + worker. Không có chuyện "chỉ bật lúc 1h sáng" — environment tính theo giờ tồn tại. Vì vậy MWAA chỉ đáng khi có nhiều DAG **xuyên hệ thống**; việc nội bộ Snowflake để Task/DT rẻ hơn nhiều lần.

#### Terraform: state là sự thật, provider là nguồn bẫy

- Backend: S3 (versioning) + DynamoDB lock `mochi-tf-lock`; `backend.hcl` theo env; **không commit state**.
- CI: `terraform plan -detailed-exitcode` (exit 2 = có thay đổi) → upload `tfplan` → approve → `apply` **đúng artifact đó** (không plan lại).
- Drift: 3 thứ `plan` **không bao giờ** thấy — task resume/suspend bằng tay, grant bằng tay, `ALTER` bằng tay. Chỉ post-apply assert bắt được.

| Bẫy provider `snowflakedb/snowflake ~> 0.95` | Chi tiết | Cách chặn |
|---|---|---|
| **Task tạo mới ở trạng thái `SUSPENDED`** | Nâng provider hoặc đổi `when`/`sql_statement` → force recreate → task mới **không chạy**, `apply` vẫn xanh | Post-apply assert + `SYSTEM$TASK_DEPENDENTS_ENABLE` |
| `enabled = true` không đủ | Ý nghĩa `enabled`/`started` khác nhau giữa các version | Assert bằng SQL (`SHOW TASKS` → `state`), đừng tin attribute |
| Pipe: đổi `definition` = **force recreate** | Pipe mất trạng thái, cần `ALTER PIPE ... REFRESH` | `lifecycle { ignore_changes }` **có ghi lý do**, hoặc pin version |
| Warehouse tạo ra là **đang chạy** | Tính tiền từ giây đầu | `initially_suspended = true` (bắt buộc) |
| Stream `show_initial_rows = true` | Lần đọc đầu trả **toàn bộ bảng** như INSERT → MERGE khổng lồ | `false`, trừ khi bootstrap có chủ đích |
| Hai người apply cùng lúc | State cũ ghi đè → lệch 3 resource, phát hiện sau 2 ngày | DynamoDB lock: lỗi rõ ràng thay vì hỏng âm thầm |

```bash
# post-apply smoke check — thiếu bước này thì "apply xanh" là vô nghĩa
snowsql -q "show tasks in account"           # KHÔNG được có state = suspended
snowsql -q "show pipes in schema raw.public" # executionState phải RUNNING
snowsql -q "show streams in schema raw.public"       # stale = false
snowsql -q "show dynamic tables in schema analytics.public"  # scheduling_state = ACTIVE
```

#### Governance: khai báo ≠ thực thi

| Tầng | Công cụ | Trả lời câu hỏi |
|---|---|---|
| **Khai báo** | dbt `meta` (`pii`, `pii_category`, `gdpr_basis`, `owner`) | "ai khai báo, tự khi nào" |
| **Thực thi** | Snowflake masking policy / row access policy / `revoke` | "dữ liệu có thực sự bị che không" |
| **Chứng minh** | Alation + `ACCESS_HISTORY` + `OBJECT_DEPENDENCIES` + `catalog.json` | "ai đã đọc, cột này từ đâu ra" |

- PII khai báo **một lần** trong `schema.yml` → sinh `ops.pii_columns` → Alation custom field. Không nhập tay 4.000 cột.
- Column lineage chỉ tồn tại khi có `catalog.json` (cần chạy `dbt docs generate` với warehouse); `select *` **xoá** lineage — macro `mochi_star` đưa **62 model → 0**.
- `OBJECT_DEPENDENCIES` cho graph object (0 đồng), `ACCESS_HISTORY` cho column-level read lineage **thật**.
- **Bẫy chí mạng:** tag PII trong dbt mà không có masking policy = **tài liệu**, không phải kiểm soát. Audit hỏi "cột này có bị lộ không" — câu trả lời phải là policy, không phải tag.

---

## PHẦN 3 — TƯ DUY THIẾT KẾ HỆ DỮ LIỆU PHÂN TÁN

### 3.1 Hai mặt phẳng: ingestion **không** được có business logic

**Nguyên tắc:** ingestion chỉ làm 3 việc — di chuyển byte · ghi metadata kỹ thuật (`_loaded_at`, `_ingest_ts`, `_seq`) · ghi **append**. Không dedupe, không join, không cast theo nghiệp vụ, không `UPDATE` tại chỗ.

4 lý do, theo thứ tự quan trọng:

1. **Replayability.** RAW append-only + file gốc trên S3 ⇒ mọi lỗi transform sửa được bằng cách chạy lại từ RAW. Nếu ingestion đã dedupe/ghi đè, bạn mất khả năng tái tạo **đúng cái đã đến**.
2. **Audit.** Câu "hệ thống nhận được gì lúc 22:14" chỉ trả lời được nếu giữ nguyên dữ liệu đến.
3. **Tách failure domain.** DMS/Glue/Snowpipe chết không làm hỏng dữ liệu đã vào; lỗi nghiệp vụ không phải chạm vào ingestion.
4. **Chi phí.** Append-only giữ thứ tự ghi tự nhiên → prune theo thời gian gần như miễn phí. `UPDATE` tại chỗ tạo version churn: Time Travel phình, micro-partition phân mảnh, result cache invalidate liên tục.

**Giá phải trả:** storage tăng và mọi dedupe trở thành compute ở tầng sau. Trade-off này **có chủ đích**: storage $23/TB-tháng rẻ hơn compute $3/credit rất nhiều.

| Tầng | Ai ghi | Được làm | **Không** được làm |
|---|---|---|---|
| **RAW** | Snowpipe, `COPY` replay | append + metadata | dedupe, join, update, business rule |
| **CURATED** | Stream+Task, dbt snapshot | dedupe, soft delete, SCD2 | gọi API/Spark, đọc S3 trực tiếp |
| **ANALYTICS** | dbt (`DBT_PROD`) | join, aggregate, test | ghi tay, `insert` trần |
| **OPS** | task monitor, CI | log/alert/cost | chứa dữ liệu nghiệp vụ |

> **Câu chốt:** *"Nếu ingestion có logic nghiệp vụ, bạn không còn nguồn sự thật nào để so sánh khi logic đó sai."*

### 3.2 At-least-once là sự thật — idempotent là lựa chọn thiết kế

**Vì sao không thể exactly-once end-to-end.** Mỗi chặng có transaction boundary riêng; không có distributed transaction giữa Postgres → S3 → SQS → Snowflake:

| Chặng | Cam kết thực tế |
|---|---|
| Postgres commit → WAL | exactly-once ở nguồn |
| DMS đọc slot → ghi S3 | **at-least-once** (restart phát lại) |
| S3 → SQS | at-least-once (notification có thể lặp) |
| Snowpipe `COPY` | dedupe **file-level** 64 ngày, không phải record-level |
| Stream → MERGE | phụ thuộc logic của bạn |
| Firehose → S3 | at-least-once (đo được **0,3%** trùng) |

⇒ Duplicate là **tất yếu**. Câu hỏi đúng không phải "làm sao tránh" mà **"làm sao chạy lại 10 lần vẫn ra 1 kết quả"**.

**Công thức idempotent 5 lớp:**

1. **Business key bất biến** — `(order_id, product_id, line_type)`, **không** phải `line_no` do hệ nguồn sinh và tái sinh (partial refund làm `line_no` đổi → MERGE insert thay vì update ⇒ duplicate).
2. **Dedupe trong window** — `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY ...) = 1` trước khi MERGE (nếu không: `Duplicate row detected during DML action`).
3. **Tie-break có tổng thứ tự** — `updated_at` → `_seq` (thứ tự trong file) → `_loaded_at`. Chỉ có `updated_at` thì hai bản ghi cùng giây phụ thuộc thứ tự engine ⇒ **không deterministic**.
4. **Lookback theo `_loaded_at`** (3 ngày) để bản ghi đến muộn vẫn được xét lại. Lookback là chi phí mua an toàn: tính bằng `ngày × dữ liệu`, và pruning cứu được 3 ngày (`~40 GB`) chứ không cứu được 30 ngày.
5. **`MERGE`, không `INSERT`** + `WHEN NOT MATCHED BY SOURCE` nếu cần lan truyền xoá — nhưng **phải scope theo partition**, nếu không nó xoá sạch bảng.

```sql
merge into curated.orders t
using (
    select order_id, customer_id, status, amount, updated_at
    from raw.orders
    where _loaded_at >= dateadd('day', -3, (select max(_loaded_at) from curated.orders))
    qualify row_number() over (
        partition by order_id
        order by updated_at desc, _seq desc, _loaded_at desc) = 1
) s on t.order_id = s.order_id
when matched and s.updated_at >= t.updated_at then update set
     t.status = s.status, t.amount = s.amount, t.updated_at = s.updated_at
when not matched then insert (order_id, customer_id, status, amount, updated_at)
     values (s.order_id, s.customer_id, s.status, s.amount, s.updated_at);
```

**Ba điều kiện khiến "idempotent" thành lời nói suông:**

- Key **không** bất biến (dùng `line_no`, `row_number()` của nguồn, hoặc timestamp làm key).
- Watermark = `max(updated_at)` của **target** (mất late-arriving, mất backfill — p99.9 trễ 51 giờ ở Mochi).
- Còn **một** model dùng `materialized='append'`/`INSERT` trần ở đâu đó trong DAG: chạy lại 2 lần ra 2 bản, và mọi thứ phía sau sai gấp đôi.

### 3.3 Đo SLA bằng phân phối và 4 tín hiệu — không bằng tính từ "real-time"

**Ba mốc thời gian, đừng trộn:**

| Mốc | Ví dụ | Dùng để |
|---|---|---|
| **Event time** | `order_paid_at` | business logic, partition, báo cáo |
| **Ingestion time** | `_loaded_at` | watermark incremental, đo freshness |
| **Query time** | lúc BI chạy query | SLA hiển thị, cache |

"Real-time" không phải một con số. Câu đúng: **"p50 2'20, p95 4', p99 6–7 phút — và Ops không query p99"**. Nếu ai hỏi "real-time không?", câu trả lời phải là một phân phối + định nghĩa vi phạm.

**4 tín hiệu, mỗi tín hiệu bắt một loại sự cố khác nhau:**

| Tín hiệu | Công cụ | Bắt được | Đã bắt sự cố nào ở Mochi |
|---|---|---|---|
| **Freshness** | `dbt source freshness` (`loaded_at_field: _loaded_at`, `warn_after 2h` / `error_after 6h`) | pipeline im lặng, không ghi gì | hot shard, phát hiện 09:12 |
| **Volume anomaly** | generic test so median 7 ngày ±50% | ghi ít hơn / gấp 3 lần | Glue reprocess 4,1× |
| **Task/job state** | `TASK_HISTORY`, post-apply assert, `SYSTEM$PIPE_STATUS`, `scheduling_state` | task suspended, pipe tắc, DT dừng refresh | 2 ngày không consume stream |
| **Cost** | `ops.cost_daily` union 5 bảng usage | cháy tiền âm thầm | clustering $3.594 |

**Nguyên tắc alert:** đặt trên **sự vắng mặt**, không chỉ trên lỗi — "không có `SUCCEEDED`", "`pendingFileCount` tăng đơn điệu", "`MillisBehindLatest` tăng", "replication slot lag tăng". Lỗi thì hệ thống tự báo; **im lặng** thì không ai báo.

**SLA phải có 4 thành phần:** ngưỡng (`07:00 ICT`) · cách đo (`max(_loaded_at)` của bảng Finance) · người nhận alert · hành động khi vượt. Không có con số ⇒ "chậm" trở thành trạng thái bình thường — đúng cái đã xảy ra 6 tháng với batch 4 giờ.

**3 anti-pattern đo lường:**

1. Dashboard xanh vì query vào bảng **đã ngừng cập nhật** — dữ liệu cũ trông rất "ổn định".
2. Monitor **platform** (CPU, node, container) thay vì **sản phẩm** (số dòng, độ mới, doanh thu).
3. Đo **trung bình**. p50 giấu đuôi; SLA là chuyện của p95/p99.

---

## PHẦN 4 — BẢNG ĐỐI CHIẾU NHANH KHI ÔN PHỎNG VẤN

### 4.1 Kinesis Data Streams vs Firehose vs Snowpipe Streaming

| | **KDS** | **Firehose** | **Snowpipe Streaming** |
|---|---|---|---|
| Bản chất | Hàng đợi chia **shard**, nhiều consumer độc lập | Managed writer: đọc → buffer → transform → ghi S3 | API/SDK ghi **trực tiếp** vào bảng |
| Đơn vị scale | 1 MB/s hoặc 1.000 rec/s **mỗi shard** | Buffer 60s/5MB + GB ingest | Throughput row + offset token |
| Latency điển hình | ~70 ms (EFO) | ≥ buffer + Lambda (Mochi: p95 **4 phút** end-to-end, tính cả Snowpipe) | ~5 giây |
| Replay | Retention 24h (max 365 ngày) | File trên S3 (vĩnh viễn nếu không lifecycle) | **Không** — mất replay buffer |
| Ai viết consumer | Bạn (KCL/Lambda) | AWS | Bạn (client library, phải tự chạy) |
| Dedupe dựa trên | `event_id`/partition key | `event_id` | Offset token |
| Dùng khi | Nhiều consumer, fan-out, ordering theo shard | Gom file Parquet rẻ, cần raw zone | SLA < 1 phút, chấp nhận mất replay |
| Chi phí chính | shard-giờ + PUT payload + EFO | GB ingest + Lambda + PUT request | Row/throughput + storage |

### 4.2 DMS CDC vs Event Streaming (Kinesis)

| | **DMS CDC** | **Event Streaming** |
|---|---|---|
| Nguồn | **WAL** của Postgres (replication slot) | Ứng dụng gọi `put_records` |
| Ngữ nghĩa | `I`/`U`/`D`, after-image, `D` là tombstone | Append-only event, không có khái niệm update |
| Thứ tự | Theo commit, **trong từng bảng** | Chỉ trong một shard; reshard phá vỡ |
| Replay | File S3 + slot (nếu slot còn) | Retention 24h + file S3 |
| Dedupe key | PK + `_seq`/`DMS timestamp` | `event_id` |
| Schema | Schema bảng nguồn; **DDL không replicate** | Do app định nghĩa, dễ drift |
| Failure đặc trưng | Slot giữ WAL → **RDS đầy đĩa** | Hot shard → throttle → **mất record** |
| Dùng cho | Master data, giao dịch có UPDATE/DELETE | Clickstream, POS event, telemetry |

### 4.3 Stream+Task vs dbt snapshot vs Dynamic Table

| | **Stream + Task** | **dbt snapshot** | **Dynamic Table** |
|---|---|---|---|
| Cho ra cái gì | Trạng thái **hiện tại** | **Lịch sử** SCD2 (`valid_from/valid_to`) | Bảng dẫn xuất của một `SELECT` |
| Có history? | Không (trừ khi tự viết) | **Có** | Không (mỗi refresh là recompute) |
| Xoá | Soft/hard delete tuỳ logic | Chỉ khi `invalidate_hard_deletes` | Tự lan theo SELECT |
| Latency | `schedule`/`WHEN` (giây → phút) | Theo DAG (1 lần/ngày) | `TARGET_LAG` ≥ **1 phút** |
| Ghi bằng DML | **Có** (`MERGE`) | Có, qua dbt | **Không** |
| Cost driver | **Số lần warehouse resume** | Scan source + MERGE snapshot | Refresh + INCREMENTAL vs FULL |
| Failure mode | Task `SUSPENDED`, stream `STALE` | Chạy chồng, history giả | FULL âm thầm, DT bị suspend |
| Câu hỏi quyết định | "Cần xử lý `I/U/D` và soft delete?" | "Cần biết **đã từng** là gì?" | "Chỉ cần định nghĩa, không cần history?" |

### 4.4 `severity: error` vs `warn` — và `FAILED` vs `SKIPPED` vs `SUSPENDED`

| Cặp | Khác nhau ở đâu | Dùng đúng |
|---|---|---|
| **`severity: error`** | dbt trả exit code ≠ 0; `dbt build` **dừng** (`--fail-fast`), downstream không chạy | Test bảo vệ số Finance: `unique`, `not_null`, `relationships`, `accepted_values` trên cột tiền |
| **`severity: warn`** | Chỉ ghi warning, pipeline **xanh** | Chỉ cho quan sát (lệch nhẹ), **không** cho test bảo vệ doanh thu |

> Bài học đã trả giá: 380 test ở `warn` ⇒ 1,4 triệu dòng duplicate, **$680k doanh thu ảo**, phát hiện sau 2 ngày bởi con người. **Test không có `severity: error` không phải test — nó là ghi chú.**

| Trạng thái | Thuộc về | Nghĩa thật | Alert thế nào |
|---|---|---|---|
| **`FAILED`** | **Run** (`TASK_HISTORY`) | Query đã chạy và lỗi; có `error_code` | Alert ngay, kèm retry |
| **`SKIPPED`** | **Run** (`TASK_HISTORY`) | Run **không chạy**: `WHEN` false **hoặc** bị chặn overlap | Không alert; nhưng SKIPPED liên tiếp = runtime đã vượt interval |
| **`SUSPENDED`** | **Object** (`SHOW TASKS`) | Task **không được lên lịch**; **không có** entry trong `TASK_HISTORY` | Alert "không có `SUCCEEDED` trong N giờ" — đây là silent failure |

**Bốn cặp trạng thái cùng họ, dễ nhầm tiếp:**

| | Nghĩa | Hậu quả |
|---|---|---|
| `Dropped` (Lambda transform) | Record bị bỏ **vĩnh viễn** | Mất data — **không bao giờ dùng** |
| `ProcessingFailed` | Record vào `error_output_prefix`, replay được | Dùng cho **mọi** lỗi parse |
| `stale = true` (stream) | Offset đã mất, không diff được | Phải tạo lại stream + **full reload** |
| `PIPE_EXECUTION_PAUSED` / channel sai | Notification không tới pipe | File nằm trên S3, **không vào bảng**, không lỗi |

### 4.5 Các cặp từ còn lại hay bị hỏi vặn

| Cặp | Phân biệt trong 1 câu |
|---|---|
| `updated_at` vs `_loaded_at` | `updated_at` = ý định của app (có thể backdate); `_loaded_at` = sự thật của đường ống → **watermark dùng `_loaded_at`** |
| Glue bookmark vs Stream offset | Bookmark = đã đọc **file/partition** nào (state theo job); offset = đã consume **version** nào của bảng (state theo stream) |
| Time Travel vs Fail-safe | Time Travel **query được** (0–90 ngày, cấu hình được); Fail-safe **không query được** (7 ngày, không tắt) |
| S3 partition vs micro-partition | S3: thư mục do writer tạo (`dt=/hour=`); Snowflake: đơn vị lưu trữ bất biến do hệ thống tạo, prune bằng metadata |
| At-least-once vs idempotent | At-least-once = **cam kết của hệ thống**; idempotent = **tính chất bạn phải thiết kế** để duplicate vô hại |
| `auto_suspend` vs `suspend_task_after_num_failures` | Cái đầu tắt **compute** (tiết kiệm tiền); cái sau tắt **pipeline** (mất data nếu không monitor) |
| `TRUNCATE` vs `DELETE` | `TRUNCATE` rẻ nhưng **làm stale stream** và reset clustering; `DELETE` giữ Time Travel, nặng hơn |
| `TARGET_LAG` vs `schedule` | Lag = **trần freshness**, Snowflake tự quyết thời điểm; schedule = **lịch**, bạn quyết |
| `EXECUTE TASK` vs `schedule` | `EXECUTE TASK` trả về **ngay** (async); schedule mới là lặp. Đừng dùng cả hai cho cùng một việc |

### 4.6 Mười con số phải nhớ

| # | Con số | Vì sao |
|---|---|---|
| 1 | **1 credit = $3**; XS 1 → S 2 → M 4 → L 8 → … → 6XL **512** credit/giờ | Mọi bài tính cost bắt đầu từ đây |
| 2 | **60 giây tối thiểu mỗi lần warehouse resume** | Quyết định hoá đơn của workload rời rạc |
| 3 | `runtime + auto_suspend >= interval` ⇒ **24/7** | Công thức biến task 40 giây thành $2.160/tháng |
| 4 | Micro-partition **50–500 MB**; `average_depth` **1,0–1,5** tốt, **> 4** vô nghĩa | Chẩn đoán clustering bằng số, không bằng cảm nhận |
| 5 | Clustering sai key = **1.198 credit/tháng = $3.594** | Khoản **không** hiện trong warehouse metering |
| 6 | Stream sống trong `retention + MAX_DATA_EXTENSION` (**7 ngày** ở Mochi) | Quá hạn = `STALE` = full reload |
| 7 | Shard: **1 MB/s hoặc 1.000 rec/s**; EFO **2 MB/s ~70 ms** | Mọi bài toán hot shard suy ra từ đây |
| 8 | Snowpipe **60 giây/file**: 1.440 file/ngày ≈ **1.080 credit/tháng** | Lý do phải gom file |
| 9 | Glue **$0,44/DPU-giờ**, G.2X = 2 DPU, spin-up **3–4 phút** | Vì sao không chạy Glue mỗi 5 phút |
| 10 | Streaming **p50 2'20 · p95 4' · p99 6–7 phút** | "Real-time" phải là một phân phối |

### 4.7 Năm câu chốt để mở đầu bất kỳ câu trả lời nào

1. *"Bill theo giây, nhưng tối thiểu 60 giây mỗi lần resume — chính cái minimum đó mới quyết định hoá đơn."*
2. *"Storage rẻ, compute đắt, và compute tính theo thời gian **thức**. Mọi tối ưu quy về: giảm giây thức và giảm byte phải đọc."*
3. *"At-least-once là sự thật của mọi chặng; tôi không cố exactly-once, tôi cố **chạy lại 10 lần vẫn ra 1 kết quả**."*
4. *"Có 4 kiểu silent failure tôi luôn đặt alert: task **SUSPENDED**, stream **STALE**, pipe **PAUSED**, dynamic table **SUSPENDED** — không cái nào báo lỗi."*
5. *"SLA là một phân phối, không phải một tính từ: p50/p95/p99 + định nghĩa vi phạm + người nhận alert."*

---

## Đọc tiếp

| Muốn đào sâu | File |
|---|---|
| Bối cảnh, kiến trúc, 12 câu general | [00a — Giới thiệu dự án & kiến trúc](00a-gioi-thieu-du-an-va-kien-truc.md) |
| Stream + Task + Dynamic Table (code đầy đủ) | [01 — Snowflake Streams/Tasks/Dynamic Tables](01-snowflake-streams-tasks-dynamic-tables.md) |
| dbt incremental, test, CI/CD | [02 — dbt Incremental + Data Quality + CI/CD](02-dbt-incremental-data-quality-cicd.md) |
| Kinesis, Firehose, Snowpipe end-to-end | [03 — Kinesis + Firehose + Snowpipe](03-kinesis-firehose-snowpipe.md) |
| Audit và cắt chi phí | [04 — Snowflake Cost Optimization](04-snowflake-cost-optimization.md) |
| Airflow, Terraform, backfill | [05 — IaC + Orchestration](05-iac-va-orchestration.md) |
| Alation, lineage, PII | [06 — Alation + dbt Lineage + Governance](06-alation-va-governance.md) |
| Hối tiếc, STAR, câu bẫy, cheat-sheet | [90 — Appendix A–E](90-appendix-a-to-e.md) |