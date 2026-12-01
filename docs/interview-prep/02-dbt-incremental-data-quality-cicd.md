# CHỦ ĐỀ 2 — dbt Incremental + Data Quality + CI/CD

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

| Thuật ngữ | Là gì |
|---|---|
| **dbt (Core)** | Công cụ chạy SQL + Jinja trên warehouse, quản lý **model, test, docs** bằng file trong git. "Core" = bản CLI tự host, khác dbt Cloud. |
| **Model** | 1 file `.sql` = 1 bảng hoặc view. `{{ ref('x') }}` vừa thay tên bảng vừa tạo ra **dependency graph**. |
| **Materialization** | Cách model được ghi ra: `view`, `table`, `incremental`, `ephemeral`. Chọn sai = sai toàn bộ chi phí. |
| **Incremental model** | Model chỉ xử lý phần dữ liệu mới trong những lần chạy sau; block `{% if is_incremental() %}` là nơi bạn tự chịu trách nhiệm. |
| **`is_incremental()`** | Trả `TRUE` khi: model là incremental **và** target đã tồn tại **và** không có `--full-refresh`. Ở dev (chưa có bảng) luôn `FALSE` → bug incremental không tái hiện được ở dev. |
| **`unique_key`** | Khoá để dbt MERGE dòng mới vào bảng đích. Phải là **business key bất biến**, không phải khoá kỹ thuật của hệ nguồn. |
| **Incremental strategy** | `append` (chỉ thêm), `merge` (mặc định trên Snowflake), `delete+insert`. `merge` sinh ra `MERGE INTO` → cần `unique_key` và source phải dedupe. |
| **Lookback** | Số ngày đọc lại quá khứ mỗi lần chạy, để không mất late-arriving data. Là **chi phí mua an toàn**. |
| **Jinja / macro** | Jinja là template engine (`{{ }}`, `{% %}`); macro là hàm Jinja dùng lại — `mochi_star()` của tôi là một macro. |
| **`schema.yml`** | Nơi khai báo `description`, `data_tests`, `meta` cho model và từng cột; đây là **hợp đồng** của dữ liệu, không phải tài liệu. |
| **Generic test** | Test dùng lại được, khai báo trong YAML: `unique`, `not_null`, `accepted_values`, `relationships`. |
| **Singular test** | Test viết bằng 1 file SQL trả về dòng lỗi; dùng khi generic test không diễn đạt được logic. |
| **dbt_utils** | Package tiện ích: `generate_surrogate_key`, `unique_combination_of_columns`, `star`. |
| **dbt_expectations** | Package test kiểu Great Expectations: `expect_table_row_count_to_be_between`, `expect_column_values_to_be_between`. |
| **`severity`** | Mức nghiêm trọng của test: `warn` (pipeline vẫn xanh) hoặc `error` (pipeline đỏ). **`warn` = dữ liệu sai mà không ai biết.** |
| **`store_failures`** | Lưu các dòng fail thành bảng để query lại — không có nó thì lúc sự cố bạn phải tự viết SQL tìm dòng trùng. |
| **Source & source freshness** | `source` = khai báo bảng nguồn ngoài dbt; freshness đo độ mới bằng `loaded_at_field` + `warn_after`/`error_after`. Đây là thứ duy nhất phát hiện "pipeline im lặng". |
| **Snapshot / SCD2** | Snapshot = cơ chế SCD2 của dbt, tự sinh `dbt_valid_from`, `dbt_valid_to`, `dbt_scd_id`. SCD2 = lưu **mọi phiên bản** của bản ghi kèm khoảng hiệu lực, thay vì ghi đè. |
| **`manifest.json`** | Kết quả `dbt parse`: toàn bộ node, `parent_map`/`child_map`, checksum, `compiled_code`. **Không cần warehouse.** |
| **`catalog.json`** | Kết quả `dbt docs generate`: danh sách cột **thật** đọc từ `INFORMATION_SCHEMA`. **Cần warehouse.** |
| **`state:modified+`** | Selector so checksum của node hiện tại với manifest của prod; `+` kéo cả downstream → đây là nền của **slim CI**. |
| **`--defer`** | Cho phép upstream **không đổi** trỏ về object của prod thay vì build lại — nhờ vậy CI chỉ chạy phần lệch. |
| **`run_results.json`** | Kết quả từng node sau mỗi lần chạy (`status`, `message`, `execution_time`) — nguồn để bắn Slack thay vì đọc log. |
| **`--full-refresh`** | Xoá và build lại từ đầu. **Không bao giờ** đặt trong cron prod (mất history, rebuild nhiều giờ). |
| **`dbt build`** | Chạy model **và** test xen kẽ theo DAG, fail-fast từng node — khác `dbt run` rồi `dbt test` riêng (model downstream chạy trên bảng chưa test). |

---

## [1] CƠ CHẾ THẬT

### 2.1 `incremental` compile ra cái gì trên Snowflake

Điều tôi phải hiểu trước khi dám sửa model của người khác: dbt **không** "ghi thêm vào bảng target" theo kiểu bạn nghĩ. Với `incremental_strategy='merge'` (mặc định trên Snowflake), dbt chạy 3 bước:

1. `create or replace transient table <target>__dbt_tmp as ( <select của bạn, đã lọc incremental> )`
2. `merge into <target> using <target>__dbt_tmp on (unique_key) when matched then update ... when not matched then insert ...`
3. swap/drop tmp.

Vì vậy **chi phí thật của incremental = chi phí SELECT phần lọc + chi phí MERGE**, và MERGE trên bảng lớn vẫn phải scan target theo join key. Nếu `cluster_by` không khớp join key, MERGE thành full scan 2TB.

`is_incremental()` trả `TRUE` chỉ khi: model đang materialize `incremental` **và** target đã tồn tại trên warehouse **và** không có `--full-refresh`. Trên máy dev chưa có bảng → luôn full build. Đây là lý do bug incremental gần như không bao giờ tái hiện ở dev.

```sql
-- những gì dbt sinh ra (rút gọn), tôi log ra từ target/compiled
merge into analytics.fct_order_lines as DBT_INTERNAL_DEST
using (
  select * from analytics.fct_order_lines__dbt_tmp
) as DBT_INTERNAL_SOURCE
on DBT_INTERNAL_SOURCE.order_line_sk = DBT_INTERNAL_DEST.order_line_sk
when matched then update set ...      -- bị giới hạn bởi merge_update_columns nếu có
when not matched then insert ...;
```

### 2.2 Lookback 3 ngày — và watermark đúng phải là gì

Model incremental ngây thơ nhất (và là cái tôi viết đầu tiên):

```sql
{{ config(materialized='incremental', unique_key='order_id') }}
select * from {{ ref('stg_orders') }}
{% if is_incremental() %}
where updated_at > (select max(updated_at) from {{ this }})
{% endif %}
```

Sai ở đâu? `max(updated_at)` của **target** không phải watermark của **nguồn**. Ba kiểu chết:

- **Late-arriving**: event có `updated_at` = hôm qua nhưng đến hôm nay → nhỏ hơn watermark → bị bỏ vĩnh viễn.
- **Backfill**: ai đó chạy lại một bảng với data mới → watermark target nhảy lên → mất dữ liệu vĩnh viễn.
- **Clock skew**: timestamp do source system sinh ra, không đồng bộ với lúc load.

Fix chuẩn của tôi — hai lớp: lookback theo `_loaded_at` (cột do ingestion sinh ra) + dedupe trước khi merge.

```sql
{{ config(
    materialized         = 'incremental',
    unique_key           = 'order_line_sk',
    incremental_strategy = 'merge',
    cluster_by           = ['order_date'],
    on_schema_change     = 'append_new_columns',
    full_refresh         = false
) }}

with source as (
    select * from {{ ref('stg_order_lines') }}

    {% if is_incremental() %}
    -- lớp 1: lookback 3 ngày THEO _loaded_at (thời điểm mình NHẬN data),
    -- không phải updated_at của business
    where _loaded_at >= dateadd('day', -3,
          (select coalesce(max(_loaded_at), '1900-01-01'::timestamp_ntz) from {{ this }}))
    {% endif %}
),

deduped as (
    -- lớp 2: dedupe TRƯỚC khi merge, để source không bao giờ có 2 dòng cùng unique_key
    select *,
           row_number() over (
               partition by order_id, product_id, line_type
               order by _loaded_at desc, _seq desc
           ) as rn
    from source
)

select
    {{ dbt_utils.generate_surrogate_key(['order_id','product_id','line_type']) }} as order_line_sk,
    order_id, product_id, line_type, quantity, unit_price, amount,
    order_date, _loaded_at
from deduped
where rn = 1
```

Ba điểm quan trọng:
1. `_loaded_at` là **cột ingestion**, không phải business timestamp → late-arriving vẫn có `_loaded_at` mới.
2. Lookback 3 ngày = scan lại 3 ngày mỗi lần chạy. Với 2TB/ngày, 3 ngày = 6TB đọc lại nếu scan toàn bộ — nhưng vì `cluster_by order_date` + pruning, thực tế chỉ ~40GB. Nếu ai đặt lookback 30 ngày thì pruning cũng không cứu được.
3. `row_number()` dedupe **bắt buộc**, nếu không Snowflake sẽ ném `Duplicate row detected during DML action` khi source có 2 dòng cùng key — MERGE không tự chọn dòng nào.

### 2.3 `schema.yml` — test là hợp đồng, không phải decoration

Đây là chỗ tôi sai lâu nhất. Ban đầu tôi để mọi test `severity: warn` để pipeline xanh. Kết quả: pipeline xanh và dữ liệu sai 2 ngày.

```yaml
version: 2

models:
  - name: fct_order_lines
    description: "Grain: 1 dòng = 1 order line sau dedupe. Unique key: order_line_sk."
    config:
      contract:
        enforced: true
    columns:
      - name: order_line_sk
        data_type: varchar
        description: "surrogate key của (order_id, product_id, line_type)"
        data_tests:
          - unique:
              severity: error          # <- KHÔNG để warn
              config: { store_failures: true }
          - not_null:
              severity: error

      - name: status
        data_type: varchar
        data_tests:
          - accepted_values:
              severity: error
              arguments:
                values: ['created','paid','shipped','delivered','cancelled']

      - name: customer_id
        data_type: varchar
        data_tests:
          - relationships:
              severity: error
              arguments:
                to: ref('dim_customer')
                field: customer_id

    data_tests:
      # bắt duplicate theo BUSINESS key — cái test mà tôi ĐÃ THIẾU (xem [4])
      - dbt_utils.unique_combination_of_columns:
          severity: error
          arguments:
            combination_of_columns: ['order_id', 'product_id', 'line_type']

      - dbt_expectations.expect_table_row_count_to_be_between:
          severity: error
          arguments:
            min_value: 200000
            max_value: 8000000

      - dbt_expectations.expect_column_values_to_be_between:
          severity: error
          arguments:
            column_name: amount
            min_value: 0
            max_value: 100000
            row_condition: "status != 'cancelled'"
```

Và **source freshness** — thứ duy nhất phát hiện được "pipeline im lặng":

```yaml
sources:
  - name: raw
    database: RAW
    schema: PUBLIC
    config:
      freshness:
        warn_after:  { count: 2, period: hour }
        error_after: { count: 6, period: hour }
      loaded_at_field: _loaded_at
    tables:
      - name: orders
      - name: order_items
```

```bash
dbt source freshness --select source:raw   # exit code 2 nếu vi phạm error_after
```

### 2.4 Volume anomaly test tự viết

`expect_table_row_count_to_be_between` với hằng số không bắt được "hôm nay ít hơn 80% so với mọi ngày". Tôi viết generic test so với median 7 ngày:

```sql
{% test volume_anomaly(model, lookback_days=7, tolerance=0.5) %}
with daily as (
    select date_trunc('day', _loaded_at)::date as d, count(*) as n
    from {{ model }}
    where _loaded_at >= dateadd('day', -{{ lookback_days }}, current_date)
      and date_trunc('day', _loaded_at)::date < current_date
    group by 1
),
baseline as ( select median(n) as med from daily ),
today as (
    select count(*) as n from {{ model }}
    where date_trunc('day', _loaded_at)::date = current_date
)
select * from today cross join baseline
where today.n < baseline.med * (1 - {{ tolerance }})
   or today.n > baseline.med * (1 + {{ tolerance }})
{% endtest %}
```

Gọi trong `schema.yml`:
```yaml
    data_tests:
      - volume_anomaly:
          arguments: { lookback_days: 7, tolerance: 0.5 }
```

### 2.5 GitHub Actions slim CI với `state:modified+`

Đây là thứ khiến CI từ 38 phút xuống 6 phút. Cơ chế: dbt **không** cần so sánh code bằng git — nó so sánh `manifest.json` của PR với `manifest.json` của môi trường prod. Node nào có `checksum` khác → `state:modified`. Hậu tố `+` = kéo cả downstream.

```yaml
name: dbt-slim-ci
on:
  pull_request:
    paths: ['dbt/**', '.github/workflows/dbt-slim-ci.yml']

env:
  DBT_PROFILES_DIR: ./dbt
  SNOWFLAKE_ACCOUNT:   ${{ secrets.SNOWFLAKE_ACCOUNT }}
  SNOWFLAKE_USER:      ${{ secrets.SNOWFLAKE_CI_USER }}
  SNOWFLAKE_PASSWORD:  ${{ secrets.SNOWFLAKE_CI_PASSWORD }}

jobs:
  slim-ci:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-python@v5
        with: { python-version: '3.11' }

      - name: Install dbt
        run: pip install -r dbt/requirements.txt   # dbt-snowflake==1.8.3, dbt-utils, dbt-expectations

      - name: dbt deps + parse
        working-directory: dbt
        run: dbt deps --target ci && dbt parse --target ci

      - name: Pull prod manifest (state for --defer)
        run: |
          aws s3 cp s3://mochi-dbt-artifacts/prod/manifest.json ./prod-state/manifest.json

      - name: Danh sách model sẽ chạy
        working-directory: dbt
        run: dbt ls --select state:modified+ --state ../prod-state --output name

      - name: Build slim (dùng prod object cho upstream chưa đổi)
        working-directory: dbt
        run: |
          dbt build --select state:modified+ \
                    --defer --state ../prod-state \
                    --target ci --fail-fast
```

Và job trên `main` để **refresh manifest** — nếu bước này chết thì slim CI mất tác dụng (nó sẽ build lại tất cả vì `state:modified` không so được):

```yaml
  update-prod-manifest:
    if: github.ref == 'refs/heads/main'
    needs: slim-ci
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: pip install -r dbt/requirements.txt
      - working-directory: dbt
        run: dbt deps && dbt parse --target prod
      - run: aws s3 cp dbt/target/manifest.json s3://mochi-dbt-artifacts/prod/manifest.json
```

### 2.6 Snapshot SCD2

Snapshot là cách duy nhất trong dbt giữ lịch sử **mà không phải tự viết MERGE SCD2**. Nó tạo bảng `<snapshot_name>` với `dbt_valid_from`, `dbt_valid_to`, `dbt_scd_id`, `dbt_is_deleted`.

```sql
{% snapshot snp_customer %}
{{
  config(
    target_schema          = 'snapshots',
    unique_key             = 'customer_id',
    strategy               = 'timestamp',
    updated_at             = 'updated_at',
    invalidate_hard_deletes = true
  )
}}
select customer_id, email, segment, country, updated_at
from {{ ref('stg_customers') }}
{% endsnapshot %}
```

Điều tôi ước mình biết sớm hơn: `strategy='timestamp'` chỉ đúng khi `updated_at` **đáng tin**. Với nguồn Postgres qua DMS, `updated_at` do app set nên có bảng bị backdate → snapshot không tạo version mới. Với những bảng đó tôi dùng `strategy='check'` + `check_cols='all'` (chậm hơn, scan toàn bộ, nhưng đúng).

### 2.7 Slack alerting — đọc `run_results.json`, không đọc log

```python
# scripts/notify_slack.py — chạy ở bước cuối, if: always()
import json, os, requests

with open("dbt/target/run_results.json", encoding="utf-8") as f:
    res = json.load(f)

bad = [r for r in res["results"] if r["status"] in ("fail", "error", "skipped")]
if not bad:
    raise SystemExit(0)

lines = []
for r in bad[:15]:
    msg = (r.get("message") or "").splitlines()[0][:180]
    lines.append(f"• `{r['unique_id']}` — *{r['status']}* — {msg}")

requests.post(
    os.environ["SLACK_WEBHOOK"],
    json={"text": f":red_circle: *dbt: {len(bad)} node lỗi* (run {res['metadata']['invocation_id'][:8]})\n"
                  + "\n".join(lines)},
    timeout=10,
)
```

### 2.8 Anti-pattern tôi đã từng mắc (kể ra khi phỏng vấn rất ăn điểm)

| Anti-pattern | Hậu quả thật |
|---|---|
| `select *` trong model incremental | Nguồn thêm cột → schema drift → MERGE fail giữa đêm |
| Không dedupe source trước MERGE | `Duplicate row detected during DML action`, pipeline đỏ |
| Test `severity: warn` | Pipeline xanh, dữ liệu sai 2 ngày (chính là sự cố [4]) |
| `dbt run` rồi `dbt test` riêng | Model downstream chạy trên bảng chưa được test → lỗi lan |
| `--full-refresh` trong cron prod | Xoá sạch bảng, rebuild 4 tiếng, mất SCD2 history |
| Snapshot trên `ref()` của một view không có `updated_at` | Toàn bộ bảng thành 1 version, không có lịch sử |
| `unique_key` là cột nullable | NULL != NULL → không match → insert trùng |
| Lookback theo `max(updated_at)` của target | Mất late-arriving data |

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"Cái làm tôi mất ăn ngủ ở dbt không phải incremental, mà là **tin vào cái test xanh**. Bọn tôi có 140 model, 380 test. Tháng 1 tôi để toàn bộ test `severity: warn` vì "pipeline đỏ 3 lần/tuần thì không ai xem nữa". Đúng là không ai xem nữa — kể cả tôi.

Ngày 22/01, Analytics Engineer báo doanh thu trên dashboard tăng 94% so với tuần trước. Không phải spike thật. Tôi mất 40 phút mới hiểu: model `fct_order_lines` incremental, `unique_key = (order_id, line_no)`. Upstream POS system renumber `line_no` khi có partial refund — cùng một dòng sản phẩm, `line_no` cũ 3, `line_no` mới 7. Với dbt, đó là dòng mới hoàn toàn → MERGE insert thay vì update. Duplicate tích trong 2 ngày, 1.4 triệu dòng thừa, doanh thu ảo $680k.

Cái đau nhất: tôi **đã có** `dbt_utils.unique_combination_of_columns` trên `(order_id, product_id, line_type)` — đúng cái bắt được bug này — nhưng nó `severity: warn` nên nằm im trong `run_results.json` suốt 2 ngày.

Tôi sửa 4 thứ, theo đúng thứ tự ưu tiên: (1) `unique_key` đổi sang `order_line_sk` = surrogate key hash của business key, không dùng `line_no` nữa; (2) toàn bộ test critical lên `severity: error` + `store_failures: true`; (3) thêm lookback 3 ngày theo `_loaded_at` thay vì watermark `max(updated_at)`; (4) thêm volume anomaly test so với median 7 ngày để bắt "số lượng lệch" chứ không chỉ "khoá trùng".

Trade-off: test `error` làm pipeline đỏ thật, 1 lần/tuần, và tôi phải trực. Nhưng số liệu sai 2 ngày đắt hơn nhiều. Kết quả: 3 tháng sau, tỷ lệ pipeline fail do data quality tăng từ 0 (vì không ai bắt) lên 6 lần/tháng, và **0** sự cố số liệu sai được báo từ phía business. Tôi hối tiếc duy nhất là đã không bật `store_failures` từ đầu — 2 ngày đó tôi phải tự viết SQL để tìm xem dòng nào trùng."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Lookback 3 ngày — tại sao không phải 7? Và lookback dựa trên cột nào?"**

Dựa trên `_loaded_at` — timestamp do ingestion ghi lúc data **vào** warehouse, không phải `updated_at` của business, vì late-arriving event mang `updated_at` cũ. Con số 3 đến từ đo thật: tôi query `datediff` giữa `_loaded_at` và `updated_at` trên 30 ngày dữ liệu thật, p99.9 = 51 giờ, max = 62 giờ → 3 ngày là margin 16%. Trade-off là chi phí: lookback 3 ngày với 2TB/ngày = đọc lại 6TB mỗi lần chạy, nhưng nhờ `cluster_by(['order_date'])` pruning chỉ còn ~40GB. Nếu tôi đặt 7 ngày thì chi phí tăng gần gấp đôi mà không bắt thêm được gì — và quan trọng hơn, lookback không phải lưới an toàn duy nhất: tôi còn có test `unique_combination_of_columns` và volume anomaly. Lookback chỉ chống late-arriving, test chống logic sai.

**Q2: "`state:modified+` hoạt động thế nào? Nếu tôi đổi macro dùng chung thì sao?"**

dbt diff `checksum` của từng node giữa `manifest.json` hiện tại và prod manifest lưu ở S3. Node đổi → `modified`; `+` kéo downstream. Bẫy: **macros, `dbt_project.yml`, packages** cũng là node trong manifest — nếu bạn đổi một macro dùng chung, tất cả model gọi macro đó sẽ `modified`, nên slim CI vẫn đúng. Nhưng nếu chỉ đổi file `.sql` mà **không** đổi kết quả compile (ví dụ thêm comment), checksum vẫn đổi → chạy lại vô ích. Ngược lại, nguy hiểm hơn: nếu job update `manifest.json` trên `main` chết, prod manifest thành cũ → `state:modified` so với bản cũ → CI build đúng nhưng **chạy trên schema CI**, không phải prod; test vẫn pass vì logic đúng, nhưng bạn mất khả năng phát hiện breaking change do `--defer` trỏ sai. Vì vậy tôi monitor tuổi của `manifest.json` trên S3, alert nếu > 24 giờ.

**Q3: "Snapshot `strategy='timestamp'` khác `'check'` thế nào? Sao không tự viết SCD2 bằng MERGE?"**

`timestamp` so `updated_at` của dòng mới với `dbt_valid_from` của version hiện tại — rẻ, nhưng **tin** vào nguồn set đúng `updated_at`. `check` so sánh giá trị các cột `check_cols` (hoặc toàn bộ dòng nếu `'all'`) — đắt vì scan full bảng mỗi lần, nhưng không phụ thuộc timestamp. Tôi dùng `timestamp` cho 30 bảng có `updated_at` đáng tin (từ app ORM), `check` cho 8 bảng DMS-replicated có app-level backdate. Tôi **không** tự viết MERGE SCD2 vì 2 lý do: snapshot idempotent và có `invalidate_hard_deletes` sẵn; và tự viết thì bạn phải tự xử lý "dòng bị xoá ở nguồn" — cái này 90% team làm sai. Đổi lại, snapshot chạy **tuần tự, không parallel** và không nằm trong `--select state:modified+`, nên pipeline snapshot của tôi là một job riêng chạy 02:00, mất 22 phút.

---

## [4] SỰ CỐ THẬT — Duplicate `fct_order_lines` 2 ngày, doanh thu ảo $680k

**Phát hiện qua đâu:** Không phải qua test. Qua **con người**. Thứ Hai 22/01/2024, Analytics Engineer gửi Slack: "Doanh thu tuần này gấp đôi tuần trước, em check data giúp". Dashboard của anh ấy đọc trực tiếp `fct_order_lines` mà không có bất kỳ test nào ở tầng BI.

**Debug (theo đúng thứ tự tôi đã làm):**

```sql
-- Bước 1: nghi ngờ duplicate theo business key
select order_id, product_id, line_type, count(*) as n, count(distinct line_no) as n_line_no
from analytics.fct_order_lines
where order_date >= '2024-01-20'
group by 1,2,3
having count(*) > 1
order by n desc
limit 20;
-- 1.4 triệu nhóm có n = 2..5 → chắc chắn duplicate
```

```sql
-- Bước 2: xem 1 case cụ thể, lần theo line_no
select order_id, line_no, product_id, quantity, amount, _loaded_at
from analytics.fct_order_lines
where order_id = 'ORD-88213377'
order by line_no;
-- line_no 3 (23/01 01:12) và line_no 7 (23/01 03:04) — cùng product_id, cùng quantity
-- line_no 5 và 9 cũng cùng nội dung → upstream renumber theo partial refund
```

```sql
-- Bước 3: xác nhận test ĐÃ chạy và ĐÃ fail, nhưng chỉ warn
select * from analytics.dbt_test_results_daily
where test_name like '%unique_combination%order_lines%'
  and run_date between '2024-01-20' and '2024-01-23';
-- 0 dòng — vì không bật store_failures, log warn bị xoay vòng sau 7 ngày
```

**Root cause (3 lớp, không chỉ 1):**
1. **Lớp 1 — thiết kế key:** `unique_key = ['order_id','line_no']`, nhưng `line_no` là con số **do hệ nguồn sinh ra và tái sinh** khi có partial refund. Một business key thật sự phải là `(order_id, product_id, line_type)`.
2. **Lớp 2 — không có dedupe source:** dbt MERGE chỉ match theo `unique_key`; key sai thì nó làm đúng theo key sai — insert dòng "mới".
3. **Lớp 3 — test vô dụng:** `dbt_utils.unique_combination_of_columns` trên business key **đã** fail 2 ngày, nhưng `severity: warn`.

**Fix:**
1. Đổi `unique_key` sang `order_line_sk` (surrogate key hash business key).
2. Backfill: `dbt build --select fct_order_lines --full-refresh` mất 3 giờ 12 phút trên warehouse L. Tôi chọn full-refresh thay vì tự DELETE các dòng trùng, vì tôi không dám chắc điều kiện trùng đã đúng ở mọi nhánh.
3. Bật `severity: error` + `store_failures: true` cho 12 test critical (`unique`, `not_null`, `relationships`, `unique_combination_of_columns`).
4. Thêm volume anomaly test và Slack alert đọc `run_results.json`.
5. Viết lại dashboard BI trên một `mart_revenue_daily` đã được test, không đọc thẳng fact.

**Bài học:** *Test không có `severity: error` không phải test — nó là ghi chú.* Và: **`unique_key` phải là business key bất biến**, không phải khoá kỹ thuật của hệ nguồn. Câu nói tôi nói trong retro: "Chúng tôi không có n bug, chúng tôi có 1 bug key + 1 bug severity + 1 lỗi tin dashboard không có test."

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **`is_incremental()`** — cờ "chạy trên bảng có sẵn", và nó **không** đảm bảo logic đúng; mọi thứ trong block này là trách nhiệm của mình, không của dbt.
2. **Lookback** — số ngày phải đọc lại về quá khứ để không mất late-arriving, đặt theo `_loaded_at`; đây là *chi phí mua sự an toàn*, không phải *sự an toàn miễn phí*.
3. **Slim CI / `state:modified+`** — chỉ build những gì lệch so với prod manifest, nhờ vậy CI 6 phút thay vì 38; `--defer` cho phép upstream không đổi thì trỏ về prod.
4. **`severity: warn`** — cái bẫy của team "không muốn pipeline đỏ"; warn = dữ liệu sai mà không ai biết.
5. **Snapshot** — SCD2 do dbt quản lý state, và nó chỉ đúng khi `updated_at` đáng tin; `check` strategy là lưới an toàn khi không tin được timestamp.

---

## [6] WORK JOURNAL ENTRY

> **2024-01-23, Thứ Ba — ngày thứ 143**
>
> Hôm nay là ngày tồi tệ nhất của dự án. 1.4 triệu dòng duplicate trong `fct_order_lines`, 2 ngày, $680k doanh thu ảo mà CFO đã nhìn thấy trên dashboard.
>
> Tệ nhất là tôi **đã có** test bắt được bug này từ tháng 11. Nó fail 2 ngày liên tiếp. Nó chỉ là `warn`. Anand hỏi tôi "thế test để làm gì?" và tôi không có câu trả lời hay. Tôi đã tự nói "warn để team không bỏ qua alert vì nhiễu" — hoá ra tôi chính là người nhiễu.
>
> Quyết định trong ngày: bật `error` cho 12 test critical, chấp nhận pipeline có thể đỏ 1 lần/tuần và tôi phải trực. Sếp đồng ý sau 2 phút, anh ấy nói "tôi không biết là warn". Bài học: nếu stakeholder không biết test đang warn, thì warn = tắt.
>
> Chiều nay ngồi viết lại `unique_key` thành surrogate key. 3 giờ 12 phút full-refresh. Tôi ngồi nhìn cái spinner và tự nhủ: từ nay `unique_key` là business key, không bao giờ là cột do hệ khác sinh ra.

---

## [7] CÂU HỎI NGƯỢC

> "Ở bên anh/chị, khi dbt test fail thì pipeline **dừng** hay chỉ **alert**? Em hỏi vì ở dự án trước em từng để `severity: warn` cho oan toàn và nó trả giá bằng 2 ngày sai số liệu. Em muốn hiểu văn hoá ở đây: team thấy pipeline đỏ liên tục là bình thường, hay đó là sự kiện phải xử lý trong ngày?"

---