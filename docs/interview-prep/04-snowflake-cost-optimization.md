# CHỦ ĐỀ 4 — Snowflake Cost Optimization

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · Chủ đề 4/6 · đơn giá dùng xuyên suốt: **1 credit = $3**

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

| Thuật ngữ | Là gì |
|---|---|
| **Credit** | Đơn vị tiền của Snowflake compute. XS = 1 credit/giờ, S = 2, M = 4, L = 8, XL = 16, 2XL = 32. Dự án tôi quy đổi **$3/credit** (Enterprise). |
| **Virtual warehouse** | Cụm compute độc lập; nhiều warehouse = nhiều "ống tiền" riêng. Tách warehouse theo workload là cách chia chi phí **thật** (vì bill theo uptime). |
| **`auto_suspend` / `auto_resume`** | Tự tắt sau N giây không query / tự bật khi có query. Mặc định `600` nên `DEV_XS` từng "thức" 8 giờ/ngày cho 40 phút query thật. |
| **60-second minimum** | Mỗi lần warehouse resume bill **tối thiểu 60 giây**, dù query chạy 3 giây. Đây là biến số quyết định hoá đơn của workload rời rạc. |
| **Warehouse uptime** | Thời gian warehouse **đang chạy** (kể cả không có query) — đơn vị thật của hoá đơn, khác `total_elapsed_time` của query. |
| **`ACCOUNT_USAGE`** | Schema chứa toàn bộ usage/billing/audit; **trễ tới 45 phút** nên lúc đang cháy tiền phải dùng `INFORMATION_SCHEMA`. |
| **`INFORMATION_SCHEMA`** | View gần thời gian thực nhưng lịch sử ngắn hơn — dùng khi cần số liệu trong 5 phút gần nhất. |
| **`warehouse_metering_history`** | Credit theo từng warehouse theo giờ: `credits_used`, `credits_used_compute`, `credits_used_cloud_services`. |
| **`query_history`** | Từng query: `total_elapsed_time`, `bytes_scanned`, `partitions_scanned/total`, `bytes_spilled_*`, `query_tag`. |
| **`automatic_clustering_history` / `pipe_usage_history` / `serverless_task_history` / `storage_usage`** | 4 bảng của **serverless + storage** — nằm **ngoài** warehouse metering, đây là "tờ hoá đơn thứ hai" mà dashboard cost thường bỏ sót. |
| **Query Profile** | Màn hình Snowsight hiển thị operator tree của 1 query: TableScan, Join, Aggregate, output rows, spill. |
| **Partition pruning** | Bỏ qua các micro-partition không chứa dữ liệu cần đọc — thứ quyết định `bytes_scanned`. |
| **Clustering key** | Cột (hoặc biểu thức) dùng để sắp xếp lại dữ liệu nhằm pruning tốt hơn; **automatic clustering** tự recluster khi dữ liệu lệch. |
| **`average_depth` / `average_overlap`** | Chỉ số chất lượng clustering: `average_depth` 1,0–1,5 là tốt, > 4 là vô nghĩa (11,8 là thảm hoạ của tôi). |
| **Spill (local / remote)** | Tràn dữ liệu trung gian ra disk khi không vừa memory; **remote spill** = warehouse **quá nhỏ**, tăng size là đúng. |
| **Resource monitor** | Đối tượng đặt **hạn mức credit** + trigger theo % (`notify`, `suspend`, `suspend_immediate`) gắn vào warehouse. |
| **`suspend` vs `suspend_immediate`** | `suspend` chỉ chặn query **mới**; `suspend_immediate` **kill** query đang chạy (kể cả dbt run của bạn). |
| **Multi-cluster warehouse** | Tự thêm cluster khi tải cao; `min_cluster_count = 2` nghĩa là trả tiền gấp đôi **kể cả khi rảnh**. |
| **`STATEMENT_TIMEOUT_IN_SECONDS`** | Tự kill query chạy quá lâu ở cấp warehouse — hàng rào rẻ nhất chống "query lạc". |
| **`QUERY_TAG`** | Nhãn gắn vào session/query để quy chi phí về team hoặc dashboard (`team:finance;job:rev_daily`). |
| **Time Travel / Fail-safe** | Time Travel giữ phiên bản cũ 0–90 ngày (tắt được); Fail-safe thêm 7 ngày **không tắt được** → tiền storage không thể xoá, chỉ giảm được. |
| **Serverless compute** | Compute Snowflake tự cấp cho Snowpipe, serverless task, automatic clustering, search optimization — bill riêng, không qua warehouse. |

---

## [1] CƠ CHẾ THẬT

### 4.1 Credit model — cái tôi phải hiểu trước khi dám nói chữ "tối ưu"

Bốn sự thật, và 90% tranh cãi về cost trên đời chỉ là hệ quả của 4 dòng này:

| Warehouse | Credit/giờ | 1 phút | Ghi chú |
|---|---|---|---|
| XS | 1 | 0,0167 | |
| S | 2 | 0,0333 | |
| M | 4 | 0,0667 | |
| L | 8 | 0,1333 | |
| XL | 16 | 0,2667 | mỗi size gấp đôi |

1. **Bill theo giây, nhưng minimum 60 giây mỗi lần resume.** Query 3 giây trên L vẫn tốn `8 × 60/3600 = 0,1333` credit = **$0,40**. Một dashboard refresh 200 lần/ngày trên L = $80/ngày = **$2.400/tháng** chỉ để chạy những query 3 giây.
2. **Bill theo warehouse *thức*, không theo query.** Thời gian warehouse đang chạy mà không có query nào = vẫn tính tiền. Vì vậy `auto_suspend` là tham số tài chính, không phải tham số kỹ thuật.
3. **Multi-cluster warehouse nhân chi phí.** M = 4 credit/giờ; `min_cluster_count = 3` → tối thiểu 12 credit/giờ ngay cả khi không ai query.
4. **Có 3 hoá đơn khác nhau, đừng nhầm:** (a) warehouse compute → `warehouse_metering_history`; (b) serverless (Snowpipe, serverless task, automatic clustering, search optimization) → các bảng `*_history` riêng, **không** hiện trong warehouse metering; (c) storage ($23/TB/tháng) + cloud services (thường bị cap ở ~10% compute). Cái làm tôi bất ngờ trong tháng 2 là **automatic clustering $3.600 mà không một ai trong team biết nó tồn tại**.

**Phân rã hoá đơn $15k/tháng (5.000 credit) — con số tôi dựng lại từ ACCOUNT_USAGE:**

| Nguồn | Chi tiết | Credit/tháng | USD/tháng |
|---|---|---|---|
| `TRANSFORM_L` | 8 cr/h × 6 h/ngày (batch 4h + retry + backfill) | 1.440 | $4.320 |
| `BATCH_M` | 4 cr/h × 9 h/ngày (DMS → Glue → load) | 1.080 | $3.240 |
| `DEV_XS` | 1 cr/h × 8 h/ngày, `auto_suspend = 600` | 240 | $720 |
| **Serverless** | Snowpipe 1.440 file/ngày × 60 s + serverless task + clustering + search opt | 1.600 | $4.800 |
| Storage + cloud services | ~55 TB active (compression + Time Travel 3 ngày) + fail-safe | — | $1.900 |
| **Tổng** | | **~5.000** | **≈$14.980** |

Con số `DEV_XS` 240 credit/tháng nghe vô hại — cho tới khi tôi phát hiện `auto_suspend` để 600 giây (mặc định) và dev chạy query rải rác cả ngày: 8 giờ "thức" cho khoảng 40 phút query thật. **Tỷ lệ hữu ích 8%.**

### 4.2 Audit: 3 lớp query, đúng thứ tự từ trên xuống

**Lớp 1 — tiền đã tiêu ở đâu (theo warehouse/ngày):**

```sql
select
    warehouse_name,
    date_trunc('day', start_time)::date          as d,
    round(sum(credits_used_compute), 2)          as compute_credits,
    round(sum(credits_used_cloud_services), 2)   as cloud_credits,
    round(sum(credits_used), 2)                  as total_credits,
    round(sum(credits_used) * 3, 2)              as usd
from snowflake.account_usage.warehouse_metering_history
where start_time >= dateadd('month', -1, current_date())
group by 1, 2
order by d desc, total_credits desc;
```

> Lưu ý độ trễ: `ACCOUNT_USAGE` trễ tới **45 phút** (và có view gần thời gian thực hơn: `information_schema.warehouse_metering_history`, trễ vài phút). Khi đang cháy tiền trong sự cố, tôi luôn dùng `information_schema`, không dùng `account_usage`.

**Lớp 2 — query nào đốt tiền (xếp theo `total_elapsed_time`, không theo `bytes`):**

```sql
select
    query_id,
    user_name,
    warehouse_size,
    round(total_elapsed_time / 1000, 1)                    as elapsed_s,
    round(bytes_scanned / 1e9, 2)                          as gb_scanned,
    round(bytes_spilled_to_local_storage / 1e9, 2)         as gb_spill_local,
    round(bytes_spilled_to_remote_storage / 1e9, 2)        as gb_spill_remote,
    partitions_scanned,
    partitions_total,
    round(100 * partitions_scanned / nullif(partitions_total, 0), 1) as pct_partitions_scanned,
    left(query_text, 120)                                  as query_head
from snowflake.account_usage.query_history
where start_time >= dateadd('hour', -24, current_timestamp())
  and warehouse_name = 'TRANSFORM_L'
  and total_elapsed_time > 60000          -- > 60 giây mới đáng nhìn
order by total_elapsed_time desc
limit 50;
```

**Lớp 3 — quy tiền về team/dashboard (attribution):**

```sql
-- cách tôi làm: mọi query phải mang QUERY_TAG thì mới quy được chi phí
-- set ở session/BI tool/dbt profile:  ALTER SESSION SET QUERY_TAG = 'team:finance;job:rev_daily';

select
    split_part(query_tag, ';', 1) as team,
    warehouse_name,
    count(*)                      as n_queries,
    round(sum(total_elapsed_time) / 1000 / 3600, 2) as warehouse_hours_approx
from snowflake.account_usage.query_history
where start_time >= dateadd('day', -7, current_timestamp())
  and query_tag is not null
group by 1, 2
order by warehouse_hours_approx desc;
```

Điểm tôi phải nói rõ khi phỏng vấn: **attribution theo query chỉ là xấp xỉ.** Bill là theo *warehouse uptime*, nên nếu 2 team dùng chung 1 warehouse thì chi phí thời gian idle không thuộc về ai cả — và đó chính là lý do kỹ thuật để **tách warehouse theo workload**, không chỉ là "cho gọn".

### 4.3 Đọc Query Profile: 5 thứ tôi nhìn, theo đúng thứ tự

```sql
-- 1. Pruning: partitions_scanned vs partitions_total
select query_id, partitions_scanned, partitions_total, bytes_scanned
from snowflake.account_usage.query_history
where query_id = '<query_id>';
-- 40.000 / 1.200.000 = 3% → pruning tốt
-- 1.150.000 / 1.200.000 = 96% → full scan, cần clustering key hoặc viết lại filter

-- 2. Spill: dấu hiệu warehouse QUÁ NHỎ (không phải query tệ)
-- bytes_spilled_to_local_storage > 0  → aggregate/sort không vừa memory
-- bytes_spilled_to_remote_storage > 0 → nặng, thường chậm 5-20×, tăng size là đúng
```

Ba thứ còn lại tôi đọc trên Snowsight Query Profile (tab **Profile**, vì nó cho operator tree):

3. **Join explode** — `output_rows` của node Join lớn hơn nhiều tổng `input_rows`. Tôi từng thấy 1 query `fct` join `dim` không dedupe: 4,2 triệu input → 41 triệu output → chính là query làm `TRANSFORM_L` chạy 71 phút. Fix: dedupe dim bằng `QUALIFY` trước join.
4. **`percentage_scanned_from_cache`** — nếu 0% trong khi query lặp lại nhiều lần → warehouse để `auto_suspend = 60` quá ngắn (cache bị evict), hoặc query không deterministic. Đây là trade-off ngược của việc hạ `auto_suspend`: cache warehouse bị xoá sau suspend.
5. **Queue time vs execution time** — `queued_overload_time > 0` nghĩa là warehouse bị nghẽn do multi-cluster tắt hoặc do tất cả chạy cùng lúc. Tăng cluster **đắt**; dàn đều schedule thì **rẻ**.

Câu chốt tôi dùng khi phỏng vấn: *"Query chậm vì 3 lý do khác nhau, và mỗi lý do có cách xử lý ngược nhau — scan nhiều thì clustering, spill thì tăng size, join explode thì sửa SQL. Tăng size warehouse là câu trả lời đúng chỉ với 1 trong 3 trường hợp."*

### 4.4 5 cost trap (kèm con số thật của tôi)

| # | Cost trap | Cơ chế | Thiệt hại đo được |
|---|---|---|---|
| 1 | **Warehouse không bao giờ suspend** | `auto_suspend = 600` (default) + task dày, hoặc `auto_suspend = 0` | `DEV_XS` chạy 24/7 = 24 credit/ngày = **$2.160/tháng** cho 40 phút query thật/ngày |
| 2 | **Tăng size để "cho nhanh"** | Query scan 96% partition → không phải vấn đề compute | L thay vì M cho cùng query: **gấp đôi tiền, nhanh hơn 4%** |
| 3 | **Clustering key cardinality sai** | `automatic_clustering_history.credits_used` — không nằm trong warehouse metering | **1.200 credit = $3.600/tháng** (sự cố tháng 2) |
| 4 | **Warehouse dùng chung ETL + ad-hoc** | Warehouse không suspend vì BI query liên tục → ETL "miễn phí" thực ra rất đắt | `TRANSFORM_L` từ 6 h/ngày lên **14 h/ngày** = +$5.760/tháng |
| 5 | **Serverless ẩn: file nhỏ + task dày** | Snowpipe min 60 s/file; serverless task 1,5× XS | 1.440 file/ngày × 60 s = **24 giờ compute/ngày** = 1.080 credit = $3.240/tháng |

Hai trap nữa tôi liệt kê nhưng không đưa vào "top 5" vì ít xảy ra với team nhỏ:
- **Multi-cluster `min_cluster_count = 2`** để "cho chắc" → +100% tiền kể cả khi không tải.
- **Time Travel + Fail-safe storage** trên bảng raw 2 TB/ngày: 90 ngày fail-safe (không tắt được) + Time Travel 7 ngày = hàng chục TB. Tôi hạ `DATA_RETENTION_TIME_IN_DAYS = 3` cho bảng raw đã có S3 làm nguồn sự thật → tiết kiệm **~$900/tháng** tiền storage.

### 4.5 Clustering key: cardinality là tất cả

```sql
select system$clustering_information('analytics.fct_order_lines', '(order_date)');
```

Trả về JSON, tôi chỉ đọc 3 số:

```json
{
  "cluster_by_keys" : "LINEAR(order_date)",
  "total_partition_count" : 1184,
  "total_constant_partition_count" : 902,
  "average_overlap" : 0.02,
  "average_depth" : 1.31
}
```

- **`average_depth` 1,0–1,5** = tốt (mỗi giá trị key nằm trong ~1 micro-partition).
- **`average_depth` > 4** = clustering key gần như vô dụng, mà **vẫn bị tính tiền reclustering**.
- **`average_overlap`** cao = các micro-partition chồng lấn nhiều → pruning kém.

Sai lầm của tôi: tôi cluster `fct_order_lines` theo **`order_id`** (cardinality ~7 triệu/ngày). Micro-partition 50–500 MB không thể chứa 1 giá trị `order_id` trọn vẹn → Snowflake phải recluster liên tục, `average_depth` = **11,8**, và `automatic_clustering_history` ghi **1.200 credit trong tháng**. Đổi sang `(order_date)` → `average_depth` 1,31, reclustering về **95 credit/tháng**.

Rule tôi dùng: **clustering key nên có cardinality mà mỗi micro-partition chứa được nhiều giá trị** — cột ngày, cột category, cột region. Không bao giờ cluster theo PK/surrogate key. Nếu cần điểm truy cập theo `order_id` thì đó là việc của **search optimization service** (rẻ hơn nhiều so với reclustering liên tục) hoặc của việc thiết kế lại bảng.

### 4.6 RESOURCE MONITOR — phanh tự động, và 2 cái bẫy của nó

```sql
create or replace resource monitor mochi_monthly_cap
  with credit_quota  = 5000            -- ứng với ~$15k
       frequency     = monthly
       start_timestamp = immediately
  triggers
    on 75  percent do notify
    on 90  percent do notify
    on 100 percent do suspend
    on 110 percent do suspend_immediate;

alter warehouse transform_l set resource_monitor = mochi_monthly_cap;
alter warehouse batch_m     set resource_monitor = mochi_monthly_cap;
alter warehouse adhoc_s     set resource_monitor = mochi_monthly_cap;
```

Bẫy 1: **`do suspend` chỉ chặn query MỚI, query đang chạy vẫn tiếp tục** — nên 100% không có nghĩa là dừng ngay. `suspend_immediate` mới kill query đang chạy, và nó **kill luôn dbt run đang ở giữa** → tôi chỉ đặt `suspend_immediate` ở 110%, chấp nhận rủi ro pipeline fail còn hơn cháy thêm $3k.

Bẫy 2: resource monitor gắn ở **warehouse** chỉ đếm credit của warehouse đó; muốn cap toàn account thì phải `create resource monitor ... ` ở cấp account (`alter account set resource_monitor = ...`) — nó cần `ACCOUNTADMIN`, và ở dự án này tôi **không có** quyền đó. Đây là chỗ tôi nói thật khi phỏng vấn: *"phần account-level monitor do anh Architect giữ quyền ACCOUNTADMIN, tôi chỉ own monitor cấp warehouse."*

Terraform:

```hcl
resource "snowflake_resource_monitor" "monthly_cap" {
  name         = "MOCHI_MONTHLY_CAP"
  credit_quota = 5000
  frequency    = "MONTHLY"
  start_timestamp = "IMMEDIATELY"

  notify_triggers            = [75, 90]
  suspend_triggers           = [100]
  suspend_immediate_triggers = [110]
}

resource "snowflake_warehouse" "transform_m" {
  name                          = "TRANSFORM_M"
  warehouse_size                = "MEDIUM"     # hạ từ LARGE
  auto_suspend                  = 60           # hạ từ 600
  auto_resume                   = true
  initially_suspended           = true
  statement_timeout_in_seconds  = 1800
  resource_monitor              = snowflake_resource_monitor.monthly_cap.name
}

resource "snowflake_warehouse" "adhoc_s" {
  name                          = "ADHOC_S"
  warehouse_size                = "SMALL"      # tách khỏi ETL
  auto_suspend                  = 60
  auto_resume                   = true
  initially_suspended           = true
  statement_timeout_in_seconds  = 300          # BI không được chạy quá 5 phút
  resource_monitor              = snowflake_resource_monitor.monthly_cap.name
}
```

### 4.7 5 chiến lược fix + kết quả đo được

| # | Chiến lược | Trước | Sau | Tiết kiệm/tháng |
|---|---|---|---|---|
| 1 | **Right-size + `auto_suspend = 60`** — L→M cho transform, `DEV_XS` 600→60 s | L 8 cr/h; XS 8 h "thức"/ngày | M 4 cr/h; XS 4 cr/ngày | **$3.240** |
| 2 | **Tách warehouse theo workload** — `ADHOC_S` riêng cho BI, `TRANSFORM_M` chỉ ETL, mỗi cái có `statement_timeout` | `TRANSFORM_L` 14 h/ngày | `TRANSFORM_M` 5 h + `ADHOC_S` 6 h | **$1.740** |
| 3 | **Clustering key đúng** — `order_id` → `order_date`, `average_depth` 11,8 → 1,31 | 1.200 cr reclustering | 95 cr | **$3.315** |
| 4 | **Incremental hoá transform** (dbt lookback 3 ngày, chủ đề 2) — batch 4 h → 25 phút | 6 h/ngày trên L | 1,2 h/ngày trên M | **$2.760** |
| 5 | **Giảm serverless ẩn** — Firehose buffer 5 MB → 128 MB (file 1.440 → 600/ngày), gộp 11 task thành 1, serverless task cho task ngắn | 1.600 cr serverless | 700 cr | **$2.700** |
| | **Tổng** | **~$15.000** | **~$9.750** | **−35%** |

Bảng chi tiết sau tối ưu (**2.620 credit + serverless + storage**):

| Warehouse | Cấu hình | Credit/tháng | USD/tháng |
|---|---|---|---|
| `TRANSFORM_M` | M, 5 h/ngày, `auto_suspend 60` | 600 | $1.800 |
| `BATCH_M` | M, 7 h/ngày | 840 | $2.520 |
| `ADHOC_S` | S, 6 h/ngày, timeout 300 s | 360 | $1.080 |
| `DEV_XS` | XS, 4 h/ngày | 120 | $360 |
| Serverless | Snowpipe 600 file/ngày + task + clustering 95 cr | 700 | $2.100 |
| Storage + cloud | ~50 TB + cloud services | — | $1.890 |
| **Tổng** | | | **≈$9.750** |

Đây là con số tôi dùng trong phỏng vấn khi được hỏi "giảm 35% là giảm cái gì": **$3.315 từ clustering key** — không phải từ việc hạ size warehouse, và không ai trong team biết nó tồn tại cho tới khi tôi mở `automatic_clustering_history`.

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"Tháng 2 hoá đơn Snowflake của bọn tôi từ $15k lên $23k. Sếp Hà gọi tôi vào phòng, đặt cái invoice lên bàn, không nói gì. Tôi mất 3 ngày mới tìm ra toàn bộ nguyên nhân, và điều làm tôi xấu hổ là **tôi chỉ tìm được 2 trong 3** — cái thứ ba do Anand chỉ ra.

Nguyên nhân 1, $2.880: team Analytics dùng `TRANSFORM_L` làm warehouse ad-hoc. 60 query/ngày, mỗi query 4 phút trên L = 8 credit/giờ. Không ai bảo họ sai — vì trước đó không có warehouse nào khác được cấp quyền cho họ. Nguyên nhân 2, $2.160: task CDC 5 phút/lần giữ warehouse XS thức 24/7 — đúng cái tôi đã tự tay tạo ra ở chủ đề 1.

Nguyên nhân 3 tôi **không** tìm ra: automatic clustering. Tôi cluster `fct_order_lines` theo `order_id` vì nghĩ 'join hay dùng order_id thì cluster theo nó là hợp lý'. Nó ngốn 1.200 credit = $3.600/tháng, `average_depth` 11,8, và nó **không hiện** trong `warehouse_metering_history` nên mọi dashboard cost của tôi đều mù. Anand hỏi tôi một câu: 'mày đã bao giờ query `automatic_clustering_history` chưa?'.

Fix tôi làm theo thứ tự ưu tiên ROI: đổi clustering key sang `order_date` (−$3.315), tách `ADHOC_S` với `statement_timeout 300` (−$1.740), hạ `TRANSFORM_L` → `TRANSFORM_M` với `auto_suspend 60` (−$3.240), incremental hoá transform để batch 4h → 25 phút (−$2.760), giảm file nhỏ Snowpipe (−$2.700). Tổng **$15k → $9,75k, −35%** trong 6 tuần.

Trade-off tôi phải nói rõ với sếp: `ADHOC_S` nhỏ hơn nên analyst sẽ thấy query chậm hơn 2–3 lần, và tôi phải đi 'bán' điều đó. Tôi nói thẳng: 'chậm hơn 3 phút mỗi query, đổi lấy $1.740/tháng'. Họ đồng ý sau khi tôi cho họ một dashboard query nào đang chạy quá 5 phút.

Hối tiếc: tôi đặt `suspend_immediate` ở 100% ngay lần đầu và nó kill một dbt run giữa chừng lúc 2 giờ sáng. Từ đó tôi để 110%."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Query chạy 3 giây trên warehouse L tốn bao nhiêu? Tại sao?"**

Tốn `8 × 60/3600 = 0,1333` credit = **$0,40**, vì bill theo giây nhưng có **minimum 60 giây mỗi lần resume** và tính theo **thời gian warehouse thức**, không theo `total_elapsed_time` của query. Nghiêm trọng hơn: nếu 3 query như vậy đến trong 1 phút, chi phí vẫn là $0,40 cho cả cụm chứ không phải $1,20 — nên chi phí biên của query thứ 2, 3 gần bằng 0, còn chi phí biên của **lần resume đầu tiên** là toàn bộ 60 giây. Hệ quả thiết kế: (a) gom query nhỏ lại thành batch thay vì rải rác; (b) task ngắn chạy dày nên dùng **serverless task** (không có 60 s tail) hoặc dồn vào 1 root task; (c) `auto_suspend = 60` là điểm ngọt cho workload rời rạc, nhưng nếu query lặp lại trong 10 phút thì `auto_suspend` cao hơn lại rẻ hơn nhờ warehouse cache.

**Q2: "Query Profile của anh đọc gì để biết query tệ vì scan, vì spill, hay vì join?"**

Ba dấu hiệu, ba cách xử lý **ngược nhau**: (1) `partitions_scanned / partitions_total` cao (> 50%) và `percentage_scanned_from_cache` thấp → vấn đề **pruning**, xử lý bằng clustering key hoặc viết lại filter cho sargable — tăng size warehouse **không giúp gì**, chỉ đốt tiền nhanh hơn; (2) `bytes_spilled_to_remote_storage > 0` → vấn đề **memory**, tăng size là đúng và thường nhanh hơn 5–20×; (3) node Join có `output_rows` lớn hơn nhiều tổng input → **join explode** do dimension không dedupe — phải sửa SQL bằng `QUALIFY row_number()`, tăng size chỉ làm query sai chạy nhanh hơn. Tôi luôn kiểm tra theo thứ tự này vì nó từ rẻ đến đắt: sửa SQL (0 đồng) → clustering (tiền một lần) → tăng size (tiền mỗi giây).

**Q3: "Clustering key chọn thế nào? Vì sao `order_id` là sai?"**

Clustering key tốt là cột mà (a) xuất hiện trong filter/join của phần lớn query nặng, và (b) có **cardinality vừa phải** để mỗi micro-partition 50–500 MB chứa trọn nhiều giá trị — cột ngày, category, region. `order_id` có ~7 triệu giá trị/ngày nên không micro-partition nào chứa trọn 1 giá trị, `average_depth` lên 11,8, và **automatic clustering phải recluster gần như liên tục** — tôi trả $3.600/tháng cho việc đó mà pruning gần như không cải thiện. Đo bằng `system$clustering_information()`: `average_depth` 1,0–1,5 là tốt, > 4 là vô nghĩa; và luôn đối chiếu `automatic_clustering_history.credits_used` để biết mình đang trả bao nhiêu. Nếu cần truy cập điểm theo PK thì dùng **search optimization service**, rẻ và đúng mục đích hơn.

---

## [4] SỰ CỐ THẬT — Cost spike $15k → $23k trong một tháng

**Phát hiện qua đâu:** 03/02/2024, sếp Hà mở invoice tháng 1 và gọi tôi vào phòng. Nhưng thứ **đáng lẽ** phải báo trước đó là resource monitor — lúc ấy tôi chưa đặt cái nào. Đây là sự cố duy nhất trong dự án mà **hệ thống không hề báo** — con người mới là sensor.

**Debug (3 ngày, theo đúng thứ tự):**

```sql
-- Bước 1: tổng theo ngày, xem ngày nào lệch
select date_trunc('day', start_time)::date d,
       warehouse_name, round(sum(credits_used),0) credits
from snowflake.account_usage.warehouse_metering_history
where start_time >= '2024-01-01' and start_time < '2024-02-01'
group by 1,2 having sum(credits_used) > 20
order by d, credits desc;
-- TRANSFORM_L nhảy từ ~1,5 credit/ngày lên 5,8 credit/ngày từ 12/01
-- tổng warehouse metering chỉ tăng 1.310 credit ≈ $3.930 → KHÔNG đủ giải thích $8.000
```

```sql
-- Bước 2 (bước tôi suýt bỏ qua): serverless — 3 bảng riêng, không nằm trong metering
select 'snowpipe' src, sum(credits_used) cr from snowflake.account_usage.pipe_usage_history
  where start_time >= '2024-01-01' and start_time < '2024-02-01'
union all
select 'clustering', sum(credits_used) from snowflake.account_usage.automatic_clustering_history
  where start_time >= '2024-01-01' and start_time < '2024-02-01'
union all
select 'serverless_task', sum(credits_used) from snowflake.account_usage.serverless_task_history
  where start_time >= '2024-01-01' and start_time < '2024-02-01';
-- snowpipe 1.080 | clustering 1.198 | serverless_task 312
-- → clustering 1.198 credit = $3.594. ĐÂY LÀ THỦ PHẠM ẨN.
```

```sql
-- Bước 3: clustering đốt vào bảng nào
select table_name, sum(credits_used) cr
from snowflake.account_usage.automatic_clustering_history
where start_time >= '2024-01-01' and start_time < '2024-02-01'
group by 1 order by cr desc;
-- FCT_ORDER_LINES 1.141 credit (95%)
```

```sql
-- Bước 4: vì sao cluster lại đốt tiền
select system$clustering_information('analytics.fct_order_lines', '(order_id)');
-- average_depth: 11.81, average_overlap: 0.97, total_partition_count: 1184
-- → clustering key vô dụng nhưng Snowflake vẫn recluster liên tục
```

**Root cause (3 nguyên nhân cộng dồn, không phải 1):**

| Nguyên nhân | Cơ chế | Chi phí |
|---|---|---|
| Clustering key `order_id` (auto clustering) | cardinality 7M → `average_depth` 11,8 → recluster liên tục | +$3.594 |
| Ad-hoc BI chạy trên `TRANSFORM_L` | 60 query/ngày × 4 phút × L, không `statement_timeout` | +$2.880 |
| Task CDC 5 phút/lần giữ XS thức 24/7 | `runtime + auto_suspend ≥ interval` | +$2.160 |
| | **Tổng** | **+$8.634** |

**Fix + thời gian:**
1. Ngày 1: `alter table analytics.fct_order_lines drop clustering key;` → **dừng chảy máu ngay trong 2 phút**. Đây là hành động đầu tiên tôi làm, trước cả khi điều tra xong — sự cố đang chảy tiền thì phải cầm máu trước, điều tra sau.
2. Ngày 2: `create resource monitor` với trigger 75/90/100/110%.
3. Ngày 3–5: tạo `ADHOC_S`, `revoke` quyền dùng `TRANSFORM_*` khỏi role `ANALYST`, `statement_timeout 300`.
4. Tuần 2: re-cluster theo `(order_date)`, verify `average_depth` 1,31.
5. Tuần 3–6: incremental hoá transform, giảm file nhỏ Snowpipe.

**Bài học:** *Hoá đơn gồm 3 tờ, và tờ thứ 3 (serverless) không ai đọc.* Tôi thêm 1 view `ops.cost_daily` union cả `warehouse_metering_history` + `pipe_usage_history` + `automatic_clustering_history` + `serverless_task_history` + `storage_usage`, và một task bắn Slack mỗi sáng 07:00 nếu chi phí 24h vượt 1,3× trung bình 7 ngày. Từ đó tới cuối dự án không có spike nào nữa.

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **60-second minimum** — mỗi lần warehouse resume là mất tối thiểu 60 giây credit; chi phí của workload rời rạc do *số lần resume* quyết định, không do *thời gian query*.
2. **Warehouse uptime** — đơn vị thật của hoá đơn; mọi dashboard cost tính theo `total_elapsed_time` của query đều đang nói dối bạn.
3. **`average_depth`** — số micro-partition trung bình phải quét để lấy trọn 1 giá trị clustering key; 1,0–1,5 là tốt, 11,8 là tôi đã ném $3.600/tháng qua cửa sổ.
4. **Automatic clustering credits** — chi phí serverless **không** nằm trong `warehouse_metering_history`; nó nằm ở `automatic_clustering_history`, và đó là lý do mọi bảng cost của tôi từng mù.
5. **Resource monitor `suspend` vs `suspend_immediate`** — `suspend` chỉ chặn query mới, `suspend_immediate` kill query đang chạy; đặt sai mức là tự bắn vào chân pipeline lúc 2 giờ sáng.

---

## [6] WORK JOURNAL ENTRY

> **2024-02-05, Thứ Hai — ngày thứ 156**
>
> Ba ngày rồi tôi mới trả lời được câu hỏi của sếp: "$8.000 đi đâu?". Câu trả lời là 3 chỗ, và tôi chỉ tự tìm ra 2.
>
> Chỗ thứ ba làm tôi nhục: tôi cluster `fct_order_lines` theo `order_id` từ tháng 11 vì "join hay dùng order_id". Không ai review, vì clustering key trông như một chi tiết kỹ thuật nhỏ. Nó ngốn $3.594 trong một tháng và **không hiện** trên dashboard cost tôi tự làm. Anand chỉ cho tôi `automatic_clustering_history` trong 30 giây.
>
> Việc đầu tiên tôi làm sáng nay, trước cả khi hiểu hết: `drop clustering key`. 2 phút. Cầm máu trước, điều tra sau — tôi học câu này từ một buổi nói chuyện về incident response, và đây là lần đầu tôi thực sự dùng nó.
>
> Chiều nay tôi viết view `ops.cost_daily` union 5 bảng. Cảm giác kỳ lạ: tôi phải mất $8.000 để học rằng hoá đơn có 3 tờ chứ không phải 1.
>
> Việc mai: nói chuyện với Priya về `ADHOC_S`. Cô ấy sẽ không vui, và cô ấy có lý.

---

## [7] CÂU HỎI NGƯỢC

> "Bên anh/chị đang có **một warehouse dùng chung** cho ETL và ad-hoc, hay tách theo workload? Và ai có quyền `create warehouse` — DE, platform, hay analyst tự tạo? Em hỏi vì ở dự án trước, chi phí tăng 40% chỉ vì analyst không có warehouse nào phù hợp nên dùng nhờ cái L của ETL, và không ai coi đó là lỗi của họ."

---


