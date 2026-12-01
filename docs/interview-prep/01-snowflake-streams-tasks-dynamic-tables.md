# CHỦ ĐỀ 1 — Snowflake Streams + Tasks + Dynamic Tables cho CDC

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

> Đọc 2 phút để hiểu mọi thuật ngữ xuất hiện trong chủ đề. Không phải định nghĩa học thuật — đây là nghĩa tôi dùng khi làm dự án.

| Thuật ngữ | Là gì |
|---|---|
| **Snowflake** | Cloud data warehouse tách rời **compute** (warehouse) và **storage**; mọi tranh luận về cost đều quy về compute vì storage rẻ hơn nhiều. |
| **Virtual warehouse** | Cụm compute (XS→6XL) tự bật/tắt theo `auto_resume`/`auto_suspend`; tính tiền theo **giây warehouse đang chạy**, không theo query. |
| **Credit** | Đơn vị tính tiền: XS = 1 credit/giờ, S = 2, M = 4, L = 8, XL = 16. Dự án tôi quy đổi $3/credit (Enterprise). |
| **Micro-partition** | Đơn vị lưu trữ ~50–500 MB, bất biến, có min/max metadata; pruning, clustering, `average_depth` đều nói về nó. |
| **Time Travel** | Giữ phiên bản cũ của bảng 0–90 ngày. Stream **dựa vào** nó → stream không consume = storage phình. |
| **CDC (Change Data Capture)** | Bắt thay đổi ở nguồn và phản chiếu sang đích liên tục; ở đây là 50 bảng nguồn → Snowflake. |
| **Stream** | Object chứa **offset**, **không chứa data**. `SELECT * FROM stream` = "cho tôi delta kể từ lần consume cuối". |
| **Offset (`begin_version`)** | Con trỏ vào lịch sử bảng; chỉ advance khi **commit DML có DML nguồn từ stream**, nên đọc nhiều lần không mất data. |
| **Append-only stream** | Chỉ theo dõi INSERT, bỏ qua UPDATE/DELETE — rẻ hơn standard stream, dùng cho event log. |
| **`METADATA$ACTION` / `METADATA$ISUPDATE`** | Cột ảo của stream: UPDATE hiện thành **2 dòng** (DELETE cũ + INSERT mới); `ISUPDATE` cho biết cặp đó là một update. |
| **Task** | Object chạy SQL/stored procedure **bên trong** Snowflake theo `schedule` hoặc theo `WHEN` — thay cron ngoài. |
| **Task DAG** | Root task có `schedule`, task con chỉ có `AFTER <task>`; task tạo ra nằm ở trạng thái **SUSPENDED**. |
| **Serverless task** | Task không cần warehouse riêng; bill 1,5× XS tương đương nhưng **không có minimum 60 giây** như warehouse. |
| **`SYSTEM$STREAM_HAS_DATA`** | Hàm kiểm tra stream còn delta chưa consume; dùng trong `WHEN` clause, chỉ đọc metadata nên không tốn credit. |
| **Dynamic Table** | "Bảng tự refresh": khai báo bằng SELECT, Snowflake tự quyết thời điểm refresh; **không** ghi được bằng MERGE/DML. |
| **`TARGET_LAG`** | Cam kết **freshness tối đa** (>= 1 phút), không phải lịch chạy; DT downstream phải có lag >= upstream. |
| **Stored procedure (Snowflake Scripting)** | Hàm chạy trong Snowflake; tôi dùng để gộp 11 bảng vào 1 task, giảm số lần warehouse phải resume. |
| **`TASK_HISTORY`** | Hàm table-function trả về lịch sử chạy task (`state`, `error_code`, `completed_time`) — nguồn duy nhất để phát hiện "task im lặng". |
| **Terraform provider `snowflakedb/snowflake`** | Plugin để tạo/sửa warehouse, role, grant, stream, task, pipe, dynamic table bằng code thay vì bấm UI. |

---

## [1] CƠ CHẾ THẬT

### 1.1 Stream không lưu data — nó lưu một con trỏ (offset) vào table version

Điều tôi hiểu rõ nhất sau khi nghịch nát cái này: `STREAM` là một object **delta-metadata** gắn với source table, không phải một bảng chứa data. Nó giữ **offset = table version tại lần DML cuối cùng đã consume stream đó**. Khi bạn `SELECT * FROM my_stream`, Snowflake dùng `begin_version` của stream rồi diff với version hiện tại của table, **sinh ra delta bằng cách scan micro-partition chênh lệch**, chứ không đọc một "hàng đợi" nào cả.

Ba metadata column mà bạn phải thuộc lòng:

| Column | Ý nghĩa thật |
|---|---|
| `METADATA$ACTION` | `INSERT` / `DELETE` — một `UPDATE` hiện ra thành **2 dòng** (`DELETE` cũ + `INSERT` mới) |
| `METADATA$ISUPDATE` | `TRUE` khi cặp dòng đó là nửa của một UPDATE. Dùng cái này để **lọc bỏ dòng DELETE** của update và chỉ lấy INSERT |
| `METADATA$ROW_ID` | ID nội bộ để phân biệt các bản ghi cùng PK, dùng làm tie-break khi QUALIFY |

```sql
create or replace stream raw.orders_stream
  on table raw.orders
  append_only = false;   -- standard stream: có INSERT/UPDATE/DELETE
-- append_only = true chỉ dùng khi bảng insert-only (event log, clickstream)

-- xem offset còn sống không
show streams like 'ORDERS_STREAM' in schema raw;
-- cột: stale | stale_after | table_version | invalid_reason
```

**Cái offset này tiêu tốn tiền một cách âm thầm:** stream bắt Snowflake **không được prune Time Travel data** của source table kể từ `begin_version`. Table 2TB/ngày, `DATA_RETENTION_TIME_IN_DAYS = 7` → nếu stream không được consume, bạn đang trả storage cho tới 14TB phiên bản bảng. Đây là lý do tôi đặt `MAX_DATA_EXTENSION_TIME_IN_DAYS = 7` (thay vì default 14) cho các bảng raw lớn.

### 1.2 MERGE + QUALIFY ROW_NUMBER: dedupe trong chính window của stream

Trong một window 5 phút, cùng một `order_id` có thể xuất hiện 4 lần (insert, 2 update, delete). MERGE thẳng sẽ **lỗi** `Duplicate row detected during DML action` hoặc apply sai thứ tự. Pattern tôi dùng:

```sql
merge into curated.orders t
using (
    select
        order_id, customer_id, status, amount, updated_at,
        metadata$action as op
    from raw.orders_stream
    qualify row_number() over (
        partition by order_id
        order by updated_at desc, metadata$row_id desc
    ) = 1
) s
on t.order_id = s.order_id
when matched and s.op = 'DELETE' then delete
when matched and s.op = 'INSERT' and s.updated_at >= t.updated_at
    then update set t.customer_id = s.customer_id,
                    t.status      = s.status,
                    t.amount      = s.amount,
                    t.updated_at  = s.updated_at
when not matched and s.op = 'INSERT'
    then insert (order_id, customer_id, status, amount, updated_at)
         values (s.order_id, s.customer_id, s.status, s.amount, s.updated_at);
```

Điểm tinh tế: nếu trong window có **insert rồi delete cùng một PK** (net-zero), QUALIFY giữ lại dòng `DELETE`, MERGE rơi vào nhánh `when not matched and op='INSERT'` → không làm gì. Đúng. Nếu tôi không dedupe trước, MERGE sẽ insert rồi delete → 2 thao tác vô ích, và tệ hơn là fail vì duplicate.

### 1.3 Task DAG + `WHEN SYSTEM$STREAM_HAS_DATA`

```sql
-- Task gốc: có schedule, có WHEN guard
create or replace task curated.t_root_orders
  warehouse = TRANSFORM_XS
  schedule  = '5 minute'
  allow_overlapping_execution = false
  suspend_task_after_num_failures = 3
  when system$stream_has_data('RAW.ORDERS_STREAM')
       or system$stream_has_data('RAW.ORDER_ITEMS_STREAM')
as
  call curated.sp_merge_orders();

-- Task con: không schedule, chỉ AFTER
create or replace task curated.t_dim_customer
  warehouse = TRANSFORM_XS
  after curated.t_root_orders
  when system$stream_has_data('CURATED.CUSTOMER_STREAM')
as
  merge into curated.dim_customer ...;

alter task curated.t_root_orders resume;   -- BẮT BUỘC, task tạo ra là SUSPENDED
alter task curated.t_dim_customer resume;
```

`SYSTEM$STREAM_HAS_DATA` **chỉ đọc offset**, không consume, không tốn warehouse credit (nó là metadata call). Nhưng nó có 2 bẫy chết người:

1. **Race condition**: hai lần chạy task overlap nhau, cả hai đều thấy `TRUE` → cùng MERGE một delta → duplicate. Vì vậy `allow_overlapping_execution = false` là **bắt buộc**, không phải nice-to-have. Cái giá: run nào tới khi run trước chưa xong sẽ bị `SKIPPED` và **mất luôn slot đó**, đến kỳ sau mới chạy — delta không mất (stream vẫn giữ) nhưng latency tăng.
2. WHEN guard **không** thay thế được việc task phải resume. Task suspended vẫn "đếm" là healthy trong nhiều dashboard.

### 1.4 TẠI SAO Task tốn credit — con số cụ thể

Rule: warehouse bill **theo giây, minimum 60 giây mỗi lần resume**. XS = 1 credit/giờ, $3/credit (Enterprise).

**Case thật của tôi:** task chạy mỗi 5 phút, mỗi run 40 giây query, `auto_suspend = 60`.

```
Mỗi chu kỳ = 40s chạy + 60s idle chờ suspend = 100s billed
288 chu kỳ/ngày × 100s = 28,800s = 8 giờ = 8 credits/ngày
8 × $3 = $24/ngày = $720/tháng  (cho một task, chỉ merge vài chục nghìn dòng)
```

Nhưng bẫy lớn hơn là **công thức duty-cycle**:

> Nếu `task_runtime + auto_suspend >= task_interval` thì warehouse **không bao giờ suspend** → chạy 24/7.

Ví dụ run 240s + suspend 60s = 300s = đúng interval 5 phút → `24 credits/ngày = $72/ngày = $2,160/tháng` cho **một** warehouse XS. Chúng tôi từng có 3 task 5 phút lệch nhau 100 giây trên cùng warehouse → gần như 24/7. Đó là một phần của cú $23k.

Cách tôi xử lý: gộp 11 task nhỏ thành **1 root task gọi procedure** (một lần resume xử lý nhiều bảng), đổi interval 5' → 15' cho các bảng ít thay đổi, và đặt `auto_suspend = 60` **chỉ khi** runtime < interval − 60. Kết quả: 8 credits/ngày → 2.6 credits/ngày.

Serverless task (`user_task_managed_initial_warehouse_size = 'XSMALL'`, bỏ `warehouse`) bill 1.5× equivalent = 1.5 credit/giờ cho XS, nhưng **không có minimum 60s tail** vì không có warehouse để resume. Task ngắn (< 20s) chạy dày thì serverless rẻ hơn hẳn.

### 1.5 Dynamic Table — và khi nào tôi nói KHÔNG

```sql
create or replace dynamic table curated.dim_customer
  target_lag   = '10 minutes'
  refresh_mode = AUTO          -- Snowflake tự chọn INCREMENTAL nếu query hỗ trợ
  initialize   = ON_CREATE
  warehouse    = TRANSFORM_M
as
select c.customer_id, c.segment, count(o.order_id) as lifetime_orders
from raw.customers c
left join curated.orders o using (customer_id)
group by 1,2;
```

`TARGET_LAG` là **cam kết freshness tối đa**, không phải schedule: Snowflake tự quyết định refresh khi nào, miễn dữ liệu không cũ hơn lag. DT downstream phải có lag **>=** lag upstream. Minimum 1 phút.

**Khi nào tôi KHÔNG dùng DT:**
- Cần **SCD2 có history** (valid_from/valid_to, is_current) → DT không giữ được trạng thái lịch sử, mỗi refresh là recompute.
- Refresh rơi vào **FULL** mỗi lần (join/window function không incremental được) trên bảng lớn → đọc lại 2TB, đắt hơn task incremental rất nhiều. Kiểm tra `snowflake.account_usage.dynamic_table_refresh_history.refresh_action`.
- Cần **side-effect**: gửi Slack, gọi API, ghi file, `call procedure`.
- Cần **latency < 1 phút** hoặc cần control chính xác thứ tự chạy giữa các bảng.
- Cần ghi vào bảng có sẵn bằng MERGE (soft delete, upsert có điều kiện).

### 1.6 Terraform

```hcl
terraform {
  required_providers {
    snowflake = { source = "snowflakedb/snowflake", version = "~> 0.95" }
  }
}

resource "snowflake_stream_on_table" "orders" {
  database          = "RAW"
  schema            = "PUBLIC"
  name              = "ORDERS_STREAM"
  target_table      = "RAW.PUBLIC.ORDERS"
  append_only       = false
  show_initial_rows = false
}

resource "snowflake_task" "merge_orders" {
  database                        = "CURATED"
  schema                          = "PUBLIC"
  name                            = "T_MERGE_ORDERS"
  warehouse                       = snowflake_warehouse.transform_xs.name
  schedule                        = "5 minute"
  enabled                         = true
  allow_overlapping_execution     = false
  suspend_task_after_num_failures = 3
  when                            = "SYSTEM$STREAM_HAS_DATA('RAW.PUBLIC.ORDERS_STREAM')"
  sql_statement                   = file("${path.module}/sql/merge_orders.sql")
  comment                         = "CDC orders -> curated"
}

resource "snowflake_dynamic_table" "dim_customer" {
  database  = "CURATED"
  schema    = "PUBLIC"
  name      = "DIM_CUSTOMER"
  warehouse = snowflake_warehouse.transform_m.name
  target_lag { maximum_duration = "10 minutes" }
  query     = file("${path.module}/sql/dim_customer.sql")
}
```

Sự thật phũ phàng: provider `snowflake` quản lý **state** của task rất kém. Đổi `when`/`sql_statement` đôi khi force **recreate** task, và task mới sinh ra ở trạng thái **SUSPENDED**. Đây chính là gốc của sự cố ở phần [4].

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"CDC của bọn tôi đi bằng Stream + Task chứ không phải Dynamic Table, và tôi phải bảo vệ quyết định đó 3 lần với Architect. Lý do: 50 bảng nguồn, trong đó **8 bảng dimension cần SCD2** (nằm trong 14 bảng CDC) — Dynamic Table không giữ history được, mỗi refresh là recompute, nên SCD2 là no-go ngay từ đầu.

Ban đầu tôi làm ngây thơ: 1 task cho mỗi bảng, chạy 5 phút/lần, XS, auto_suspend 60 giây. Tôi tính ra 8 credits/ngày cho một task — nghe không sao. Nhưng 11 task lệch nhau trên cùng một warehouse thì warehouse gần như không bao giờ ngủ: run 40 giây + 60 giây chờ suspend = 100 giây, mà task cứ 5 phút lại đánh thức. Duty cycle vượt 30%, ba task là đủ giữ nó thức 24/7 — 24 credits/ngày, $2,160/tháng, cho một cái warehouse XS chỉ để merge vài chục nghìn dòng. Đó là một phần của cú cost spike $23k tôi kể ở chủ đề cost.

Trade-off tôi chọn: gộp 11 task thành **một root task** gọi stored procedure, mất khả năng retry riêng lẻ từng bảng, nhưng đổi lại một lần resume xử lý được 11 bảng. Tôi thêm `allow_overlapping_execution = false` — cái này tôi học bằng máu, vì lần đầu để `true`, hai run overlap, cả hai đọc cùng một offset của stream và MERGE trùng. Không phải duplicate dữ liệu cuối cùng nhờ MERGE idempotent, nhưng `TASK_HISTORY` đầy `SKIPPED` làm tôi tưởng mất data.

Cái tôi hối tiếc nhất: tôi không alert trên `state != 'SUCCEEDED'` của `TASK_HISTORY` sớm hơn. Task bị suspend là một **silent failure** — dashboard vẫn xanh, chỉ có số liệu đứng im. Sau này tôi thêm một task monitor chạy mỗi 15 phút, query `TASK_HISTORY`, bắn Slack nếu có task `FAILED` hoặc `stale_after` trong vòng 48 giờ. Không có cái đó thì tôi đã mất 2 ngày dữ liệu ở bảng orders."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Stream lưu offset thế nào? Nếu tôi `SELECT` stream 10 lần trong cùng transaction thì data có mất không?"**

Không mất. Offset chỉ advance khi **transaction commit có DML tiêu thụ stream** (MERGE/INSERT từ stream). `SELECT` thuần trong một transaction là read-only với stream — rollback thì offset y nguyên, commit mà không có DML thì cũng y nguyên. Offset bản chất là `begin_version` = table version tại lần consume cuối. Hệ quả thực tế: stream **at-least-once**, không phải exactly-once — nếu MERGE commit nhưng job bookkeeping phía sau fail, lần chạy lại đọc delta mới (không đọc lại delta cũ), nên target phải tự idempotent bằng MERGE. Và vì offset là metadata của table version, stream **không** sống sót qua retention: quá `stale_after` là stream chết, phải drop/recreate và backfill thủ công.

**Q2: "Task 5 phút/lần, auto-suspend 60 giây — tính credit. Làm sao biết một run bị bỏ?"**

XS = 1 credit/giờ, bill theo giây, min 60s/resume. Mỗi chu kỳ = runtime + 60s tail. Runtime 40s → 100s × 288 = 28,800s = 8 credits/ngày = $24/ngày. Nếu `runtime + 60 >= interval` thì warehouse không bao giờ suspend → 24 credits/ngày. Run bị bỏ hiện trong `information_schema.task_history()` với `state = 'SKIPPED'` — xảy ra khi run trước chưa xong và `allow_overlapping_execution = false`. Data **không** mất vì stream giữ offset, nhưng latency cộng dồn. Tôi monitor bằng `select count_if(state='SKIPPED')` theo giờ, alert nếu > 3 liên tiếp vì đó là dấu hiệu runtime đã vượt interval.

**Q3: "Khi nào stream bị stale, và tại sao thiết kế của anh không chống được?"**

Stream stale khi **delta chưa consume vượt quá retention window** của source table: `DATA_RETENTION_TIME_IN_DAYS` + `MAX_DATA_EXTENSION_TIME_IN_DAYS` (default 14 ngày). Nếu task bị suspend và không ai consume, đến ngày 14 Snowflake prune các version cũ → stream mất khả năng diff → `stale = true`, `stale_after = null`, `invalid_reason = 'STALE'`. Lúc đó **không có cách nào cứu** delta đó: phải `create or replace stream` (offset reset về hiện tại) và backfill từ S3/staging bằng watermark. Thiết kế của tôi chỉ giảm thiểu chứ không chống: `MAX_DATA_EXTENSION_TIME_IN_DAYS = 7` trên bảng raw lớn để buộc retention về 7 ngày, và monitor `STALE_AFTER` — nhưng biện pháp thật là alert khi task không SUCCEEDED trong 2 giờ, vì stale chỉ là triệu chứng cuối của silent failure.

---

## [4] SỰ CỐ THẬT — Task bị recreate ở trạng thái SUSPENDED, 2 ngày không consume stream

**Phát hiện qua đâu:** Thứ Hai, dashboard "Orders per hour" của team Analytics phẳng lặng từ 02:00 thứ Sáu. Không ai báo vì cuối tuần. Analytics Engineer ping tôi trên Slack: "số liệu orders của tôi đứng từ thứ Sáu, em check giúp".

**Debug:**
```sql
select name, state, scheduled_time, completed_time, error_code, error_message
from table(information_schema.task_history(
      scheduled_time_range_start => dateadd('day', -4, current_timestamp())))
where name = 'T_MERGE_ORDERS'
order by scheduled_time desc limit 20;
```
Kết quả: 0 dòng sau 02:00 thứ Sáu. Không `FAILED`, không `SUCCEEDED` — **task không hề được schedule**.

```sql
show tasks like 'T_MERGE_ORDERS' in schema curated.public;
-- state = 'suspended', owner = SYSADMIN, last_committed_on = ...
select system$stream_has_data('RAW.PUBLIC.ORDERS_STREAM');  -- TRUE, 2 ngày delta đang chờ
show streams like 'ORDERS_STREAM' in schema raw.public;
-- stale = false, stale_after = 2023-11-27 09:14  ← còn 11 ngày
```

**Root cause:** Sáng thứ Sáu tôi merge PR nâng provider Terraform `snowflakedb/snowflake` từ `0.87` lên `0.95`. Đổi version provider làm constraint `~>0.87` re-resolve, và `snowflake_task.merge_orders` bị **force replace** (đổi field `when` + provider schema change). Plan hiện `-/+ destroy and then create replacement`. Tôi đọc plan, thấy "chỉ một task", bấm apply. Task mới sinh ra **SUSPENDED** — đúng như tài liệu — nhưng câu `ALTER TASK ... RESUME` nằm trong một script bash riêng mà CI không chạy. `terraform apply` báo `Apply complete! 1 added, 1 destroyed`. Xanh. Tôi đi ăn trưa.

**Fix:**
1. `alter task curated.t_merge_orders resume;` → task chạy lại, stream có 2 ngày delta → **một** MERGE khổng lồ 41 triệu dòng, mất **47 phút** trên warehouse L (thay vì 40 giây), và làm nghẽn 6 task downstream trong DAG.
2. Kiểm tra không mất dữ liệu: stream chưa stale (11 ngày margin) → 100% delta còn nguyên. Đây là may, không phải giỏi.
3. Đưa `ALTER TASK ... RESUME` vào Terraform bằng `provisioner "local-exec"` trên `snowflake_task` — tôi biết đây là anti-pattern (Terraform không quản lý state của provisioner), nhưng nó là biện pháp rẻ nhất trong 1 ngày.
4. Thêm monitor task:

```sql
create or replace task ops.t_monitor_tasks
  warehouse = OPS_XS
  schedule  = '15 minute'
as
  insert into ops.alert_queue
  select current_timestamp(), name, state, error_message
  from table(information_schema.task_history(
        scheduled_time_range_start => dateadd('hour', -2, current_timestamp())))
  where state in ('FAILED','SKIPPED') or completed_time is null;

alter task ops.t_monitor_tasks resume;
```

**Bài học:** *Task suspended là silent failure — nó không lỗi, nó chỉ im lặng.* Alert phải đặt trên **"không có lần chạy SUCCEEDED nào trong N giờ"**, không phải trên "task failed". Và: `terraform apply` xanh không có nghĩa là hệ thống chạy. Từ đó, mọi PR infra phải kèm một smoke check sau apply: `show tasks` → assert không có task nào `suspended`.

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **Stream offset** — con trỏ `begin_version` vào lịch sử table, advance **chỉ khi commit DML tiêu thụ stream**, nên nó là nguồn sự thật duy nhất về "tôi đã xử lý đến đâu".
2. **Append-only stream** — stream trên bảng insert-only, không theo dõi DELETE/UPDATE, rẻ hơn và nhanh hơn standard stream; tôi dùng cho clickstream, không dùng cho bảng master data.
3. **TARGET_LAG** — cam kết freshness tối đa của Dynamic Table, không phải schedule; Snowflake tự chọn thời điểm refresh, nên đừng dùng nó như cron.
4. **60-giây minimum billing** — mỗi lần warehouse resume là mất tối thiểu 60 giây credit, nên với task ngắn chạy dày, chi phí do *số lần resume* quyết định chứ không do *thời gian query*.
5. **stale_after** — mốc thời gian stream sẽ chết nếu không ai consume; tôi coi nó là "deadline" và alert khi còn < 48 giờ.

---

## [6] WORK JOURNAL ENTRY

> **2023-10-16, Thứ Hai — ngày thứ 43 của dự án**
>
> Hôm nay tôi chốt xong DAG cho 12 bảng CDC đầu tiên. Ngồi từ 9h đến 4h chiều chỉ để viết lại một stored procedure merge cho 11 bảng, vì sáng nay tôi phát hiện 11 task nhỏ đang giữ warehouse XS thức gần như 24/7: 40 giây chạy + 60 giây chờ suspend, task cứ 5 phút lại đánh thức. $2,160/tháng cho một cái XS. Tôi tính đi tính lại 3 lần vì không tin.
>
> Sếp hỏi "vậy giờ phải làm lại hết à?". Tôi nói không, chỉ đổi chỗ đặt vòng lặp: một root task gọi procedure, bên trong loop 11 bảng. Mất khả năng retry từng bảng — tôi phải viết try/catch trong procedure để bảng nào lỗi thì log lại và đi tiếp, không kéo cả DAG chết. Đổi lại, một lần resume xử lý 11 bảng: 8 credits/ngày xuống 2.6.
>
> Điều duy nhất tôi không chắc: `allow_overlapping_execution = false` có làm mất slot khi run vượt 5 phút không. Anand bảo "stream giữ offset nên không mất data". Tôi tin nhưng vẫn để monitor đếm số `SKIPPED`. Mai kiểm tra.

---

## [7] CÂU HỎI NGƯỢC

> "Bên anh/chị coi transform layer là **stateful** (stream + task, tự quản offset) hay **declarative** (dynamic table, để Snowflake quyết thời điểm refresh)? Và ai là người own chi phí của việc warehouse bị đánh thức 288 lần mỗi ngày — DE team hay platform team? Em hỏi vì ở dự án trước, ranh giới đó không rõ và cost cứ âm thầm tăng cho tới lúc có spike."

---