# CHỦ ĐỀ 6 — Alation + dbt Lineage + Governance

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · Chủ đề 6/6

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

| Thuật ngữ | Là gì |
|---|---|
| **Data catalog** | Hệ thống lưu **metadata** (bảng/cột/mô tả/owner/lineage) để người ta tìm và hiểu dữ liệu mà không cần đọc code. |
| **Metadata** | "Dữ liệu về dữ liệu": schema, kiểu, mô tả, owner, tag, độ mới, ai đã query. Không có metadata thì catalog trắng. |
| **Alation** | Data catalog thương mại, mạnh về **business glossary + stewardship + workflow**, bán cho business nhiều hơn cho engineer. |
| **OCF (Open Connector Framework)** | Cách Alation kết nối nguồn: connector Python chạy theo lịch, query `INFORMATION_SCHEMA`. Chỉ lấy **cấu trúc**, không lấy lineage. |
| **MDE (Metadata Extraction)** | Job OCF chạy định kỳ để kéo bảng/cột/comment vào catalog. Tôi đặt 6 giờ/lần. |
| **QLI (Query Log Ingestion)** | Alation đọc `ACCOUNT_USAGE.QUERY_HISTORY`, parse SQL để suy ra lineage "đã thực sự chạy" + popularity. Trễ 24 giờ. |
| **Lineage** | Đường đi của dữ liệu từ nguồn tới đích. **Direct** = parse query log; **synthetic** = mình push (dbt/Airflow); **manual** = người nhập tay. |
| **Table-level vs column-level lineage** | Bảng A → Bảng B (dễ, có từ manifest) / cột `a.x` → cột `b.y` (khó, cần `catalog.json` hoặc QLI). "Lineage trắng" trong sự cố của tôi là **column-level**. |
| **`manifest.json`** | Artifact `dbt parse`: `nodes`, `parent_map`, `child_map`, `compiled_code`. **Không cần warehouse** → cho lineage **bảng**. |
| **`catalog.json`** | Artifact `dbt docs generate`: danh sách cột **thật** đọc từ `INFORMATION_SCHEMA`. **Cần warehouse** → cho lineage **cột**. |
| **Business glossary** | Tập thuật ngữ nghiệp vụ ("Doanh thu thuần", "Kênh bán") định nghĩa **một lần**, link tới **nhiều** cột ở nhiều bảng. |
| **Stewardship / steward** | Người chịu trách nhiệm **trả lời câu hỏi** về một data source/schema/table — khác "owner kỹ thuật". Tôi khai báo bằng `meta.owner`. |
| **Trust score / Popularity** | Điểm Alation tính từ: có description, có steward, có term, có được query nhiều, có rating. Là metric **duy nhất** phản ánh catalog có sống. |
| **Certified / Deprecation** | Tag trên model: `certified` = được dùng cho dashboard chính thức; `deprecated` = có ngày chết và bị chặn ở tầng BI. |
| **PII / GDPR** | PII = dữ liệu định danh cá nhân (email, số giấy tờ…); GDPR = quy định EU yêu cầu chứng minh **nguồn gốc** và **cơ sở pháp lý** của dữ liệu đó. |
| **Policy Center** | Module riêng của Alation cho compliance (GDPR/CCPA), cần license + admin — phần Anand own, không phải tôi. |
| **Custom field** | Trường tự định nghĩa trong Alation để chứa tag (ví dụ `pii_category`) — cách tôi đồng bộ PII từ dbt sang mà không cần admin. |
| **DataHub (OSS)** | Catalog mã nguồn mở của LinkedIn; lineage graph mạnh nhất nhưng phải tự vận hành Kafka + GMS + Elasticsearch + Frontend. |
| **OpenMetadata** | Catalog mã nguồn mở all-in-one (Postgres + Elasticsearch + Airflow), nhẹ hơn DataHub, có data quality tích hợp. |
| **`ACCESS_HISTORY`** | View trong `ACCOUNT_USAGE` cho **column-level read lineage** có sẵn (`OBJECT_COLUMNS_ACCESSED`) — lineage miễn phí, 0 đồng. |
| **`OBJECT_DEPENDENCIES`** | View cho dependency graph mức object (view → table, task → table), dựng từ definition thật. |
| **`dbt docs serve`** | UI lineage + column docs miễn phí của dbt (`localhost:8080`) — 80% giá trị "xem lineage" mà không cần license. |

---

## [1] CƠ CHẾ THẬT

### 6.1 Alation lấy metadata bằng 3 đường khác nhau — và chúng không đồng bộ với nhau

| Đường | Cơ chế | Cho ra cái gì | Trễ |
|---|---|---|---|
| **Metadata Extraction (MDE)** qua **OCF** connector | Connector Python chạy theo lịch, query `INFORMATION_SCHEMA` của Snowflake | Database/Schema/Table/**Column**, type, comment, tag | theo lịch, tôi đặt 6 h/lần |
| **Query Log Ingestion (QLI)** | Đọc `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY`, parse SQL | **Table/column-level lineage từ query thật**, popularity, top users | 24 h |
| **Synthetic lineage** (dbt, Airflow, custom) | Push `manifest.json` / gọi Lineage API | Lineage **theo ý định thiết kế**, có cả bảng chưa từng bị query | ngay khi push |

Điều tôi phải hiểu rõ để không nói sai khi phỏng vấn: **3 đường này độc lập và có thể mâu thuẫn.** Một bảng có synthetic lineage từ dbt nhưng QLI không thấy ai query → trong Alation nó hiện lineage nhưng Popularity = 0. Ngược lại, analyst chạy ad-hoc `create table X as select ...` → QLI sinh ra lineage mà dbt không hề biết. Khi business hỏi "bảng này từ đâu ra", tôi luôn phải hỏi tiếp: *lineage nào* — vì câu trả lời có thể khác nhau.

**Phần OCF tôi không trực tiếp làm** — Anand (Architect) cài và cấu hình connector, vì nó cần quyền admin trên Alation instance + license. Tôi biết ở mức high-level: connector Snowflake là một OCF package chạy dưới service account, cấu hình gồm host/port/warehouse, **network access** (phải bật cổng 443 và cho phép host của Alation vào IP allowlist của Snowflake), credential lưu trong Alation (không phải trong code), và **extraction scope** (chọn database/schema nào để tránh kéo 50 bảng rác). Còn lại — dbt side, glossary, PII tag, quality của metadata — là phần tôi own.

### 6.2 `manifest.json` và `catalog.json` — hai file, hai mục đích, thiếu một là mất lineage

Đây là kiến thức mà 80% người dùng dbt không có, và nó chính là gốc sự cố của tôi:

```bash
# manifest.json  ← từ `dbt parse` hoặc bất kỳ lệnh dbt nào. KHÔNG cần warehouse.
# catalog.json   ← CHỈ từ `dbt docs generate`. CẦN kết nối warehouse để đọc metadata thật.
```

```bash
dbt parse --target prod                    # → target/manifest.json
dbt docs generate --no-compile --target prod   # → target/catalog.json (+ manifest.json cập nhật)
```

| File | Chứa gì | Alation dùng để làm gì |
|---|---|---|
| `manifest.json` | `nodes` (model/test/source/snapshot), `parent_map`, `child_map`, `compiled_code`, `columns` (chỉ những cột **khai báo trong schema.yml**) | Lineage **model-level** + mô tả model |
| `catalog.json` | `nodes.<id>.columns` — **toàn bộ cột thật** của relation, lấy từ `INFORMATION_SCHEMA`, kèm `type` và `comment` | Lineage **column-level** + kiểu dữ liệu |

```bash
# kiểm tra nhanh trước khi push
jq '.nodes | length' target/manifest.json
jq '[.nodes[] | select(.resource_type=="model")] | length' target/manifest.json
jq '.nodes | to_entries | map(select(.value.columns != null)) | length' target/catalog.json
# 140 model, nhưng catalog chỉ có 78 cái có .columns → 62 model thiếu column lineage
```

**Vì sao `manifest.json` một mình không đủ:** dbt parser đọc SQL tĩnh. Model nào dùng `select *` hoặc `dbt_utils.star` thì dbt **không biết** danh sách cột — `nodes.<id>.columns` rỗng. Chỉ `catalog.json` (đọc từ warehouse) mới có danh sách cột thật. Nếu chỉ push manifest, Alation dựng được graph **bảng → bảng**, nhưng bấm vào một cột thì không có gì. Đó là "lineage thiếu metadata" trong sự cố của tôi, và nó không phải lỗi Alation.

### 6.3 Custom macro fix cho `select *`

Cách chữa gốc: bắt dbt ghi lineage cột ngay từ SQL, không phụ thuộc catalog. Macro tôi viết — wrapper quanh `dbt_utils.star` nhưng có fallback về `adapter.get_columns_in_relation`:

```sql
{# macros/mochi_star.sql #}
{% macro mochi_star(relation, except=none, prefix=none) %}
  {%- set cols = adapter.get_columns_in_relation(relation) -%}
  {%- if cols | length == 0 -%}
    {{ exceptions.raise_compiler_error(
        "mochi_star: không đọc được cột của " ~ relation ~
        ". Chạy `dbt run --empty` hoặc kiểm tra quyền INFORMATION_SCHEMA của CI user.") }}
  {%- endif -%}
  {%- for c in cols -%}
    {%- if except is none or c.name | lower not in except -%}
      {{ (prefix ~ '.' if prefix else '') ~ adapter.quote(c.name) }}
      {%- if not loop.last -%},{% endif -%}
    {%- endif -%}
  {%- endfor -%}
{% endmacro %}
```

Dùng trong model:

```sql
select {{ mochi_star(ref('stg_order_lines'), except=['_seq','_loaded_at'], prefix='o') }},
       d.segment
from {{ ref('stg_order_lines') }} o
left join {{ ref('dim_customer') }} d using (customer_id)
```

Kết quả đo được: 62 model dùng `select *` → 0 model. `catalog.json` không còn là nguồn duy nhất của column lineage, và `dbt docs` cũng hiển thị đúng cột. Trade-off: model dài hơn, diff PR ồn hơn, và khi nguồn thêm cột thì model **không** tự có cột mới (phải sửa SQL). Đó là cái giá của lineage — và với tôi nó xứng đáng, vì trước đó mỗi lần nguồn thêm cột thì mart **âm thầm có thêm cột** mà không ai biết.

### 6.4 Business Glossary + Stewardship + Trust Score — governance phải đo được

Ba khái niệm này hay bị dùng lẫn, tôi tách rõ:

- **Business Glossary term** — định nghĩa nghiệp vụ, không gắn với bảng cụ thể: "Doanh thu thuần", "Khách hàng hoạt động". Một term link tới **nhiều** cột ở nhiều bảng.
- **Stewardship** — gán **người chịu trách nhiệm** cho một data source / schema / table. Không phải "owner kỹ thuật" mà là "người trả lời câu hỏi về dữ liệu này".
- **Trust Score / Popularity** — điểm tổng hợp Alation tính từ: có description chưa, có steward chưa, có term chưa, có bị query nhiều không, có rating/review không. Đây là thứ tôi dùng để chứng minh governance **có tác dụng**, thay vì đếm "đã catalog bao nhiêu bảng".

```yaml
# schema.yml — metadata đi theo code, không nhập tay trong Alation
models:
  - name: mart_revenue_daily
    description: "Doanh thu thuần theo ngày, đã trừ refund. Grain: (order_date, channel)."
    meta:
      owner: "priya@mochi.com"          # steward
      domain: "finance"
      glossary_terms: ["Doanh thu thuần", "Kênh bán"]
      sla: "07:00 ICT"
      certification: "certified"
    columns:
      - name: net_revenue
        description: "Doanh thu sau refund, đơn vị USD, đã trừ voucher."
        meta:
          glossary_terms: ["Doanh thu thuần"]
          pii: false
```

```yaml
# dbt_project.yml — buộc mọi model tầng mart phải có meta
models:
  mochi:
    marts:
      +meta:
        domain: "unknown"     # để CI fail nếu chưa điền
```

Và một CI check (chạy trong slim CI của chủ đề 2) — **không có luật thì glossary chết sau 6 tuần**:

```python
# scripts/check_metadata.py — fail PR nếu model tầng mart thiếu metadata
import json, sys

manifest = json.load(open("dbt/target/manifest.json", encoding="utf-8"))
REQUIRED = ("owner", "domain")
bad = []
for uid, node in manifest["nodes"].items():
    if node["resource_type"] != "model":
        continue
    if not node["path"].startswith("marts/"):
        continue
    meta = node.get("meta") or {}
    missing = [k for k in REQUIRED if not meta.get(k) or meta.get(k) == "unknown"]
    if missing or not (node.get("description") or "").strip():
        bad.append(f"{node['name']}: thiếu {missing or ['description']}")

if bad:
    print("\n".join(bad))
    sys.exit(1)
print(f"OK — metadata đầy đủ cho {len(manifest['nodes'])} node")
```

Lợi ích kèm theo: script này chạy trên `manifest.json` nên **không cần kết nối warehouse**, chạy trong 2 giây, và chặn đúng loại lỗi mà governance thường chết vì: model mới thêm, không description, không owner, không ai biết của ai.

### 6.5 PII tagging — chỗ dễ bị audit nhất, và cách làm tự động

Nguyên tắc: **PII khai báo ở tầng code (dbt), rồi mới đồng bộ sang catalog.** Không ai nhập tay 4.000 cột trong Alation.

```yaml
      - name: email
        meta: { pii: true, pii_category: "contact", gdpr_basis: "consent" }
      - name: national_id
        meta: { pii: true, pii_category: "government_id", gdpr_basis: "legal_obligation" }
```

```sql
-- bảng trung gian để Alation MDE đọc (hoặc cho Alation extract như một data source riêng)
create or replace table ops.pii_columns (
    database_name varchar, schema_name varchar, table_name varchar,
    column_name   varchar, pii_category varchar, gdpr_basis varchar,
    declared_by   varchar, declared_at timestamp_ntz
);
```

```python
# scripts/export_pii.py — sinh CSV từ manifest để nạp vào ops.pii_columns
import json, csv

m = json.load(open("dbt/target/manifest.json", encoding="utf-8"))
rows = []
for uid, node in m["nodes"].items():
    if node["resource_type"] != "model":
        continue
    db, sch = (node.get("database") or "").upper(), (node.get("schema") or "").upper()
    tbl = (node.get("alias") or node["name"]).upper()
    for col_name, col in (node.get("columns") or {}).items():
        meta = col.get("meta") or {}
        if meta.get("pii"):
            rows.append([db, sch, tbl, col_name.upper(),
                         meta.get("pii_category"), meta.get("gdpr_basis"),
                         (node.get("meta") or {}).get("owner")])

with open("/tmp/pii_columns.csv", "w", newline="", encoding="utf-8") as f:
    csv.writer(f).writerows(rows)
print(f"{len(rows)} cột PII")
```

Cái tôi **không** làm được và nói thật khi phỏng vấn: Alation Policy Center (GDPR/CCPA) cần admin + license module riêng; Anand cấu hình. Tôi own phần **khai báo nguồn PII trong dbt** và đảm bảo 100% cột PII đều có `pii_category` — phần enforcement/scanning tự động để Alation lo.

### 6.6 Certification & Deprecation — phần business cảm nhận được

```yaml
    meta:
      certification: "certified"          # được phép dùng cho dashboard chính thức
      sla: "07:00 ICT"
  - name: mart_orders_experimental
    meta:
      deprecation_date: "2024-05-01"
      deprecated_in_favour_of: "mart_orders_v2"
```

Quy tắc vận hành: chỉ model `certified` được dùng cho dashboard chính thức; model `deprecated` bị chặn ở tầng BI (Metabase/Superset đọc tag). Sau 6 tháng: **34/38** mart model `certified`, 4 cái còn lại có `deprecation_date` và bị chặn. Trước đó business dùng 11 dashboard trên 3 model thử nghiệm không ai bảo trì.

### 6.7 Không có license thì practice thế nào — câu trả lời tôi dùng

Đây là câu rất hay gặp, và trả lời tốt cho thấy bạn hiểu **bản chất** lineage chứ không phải hiểu tool.

```sql
-- 1. Column-level READ lineage — có sẵn trong Snowflake, 0 đồng
select
    a.query_id,
    a.query_start_time,
    a.user_name,
    o.value:"objectName"::string as object_name,
    c.value:"columnName"::string as column_name
from snowflake.account_usage.access_history a,
     lateral flatten(input => a.object_columns_accessed) o,
     lateral flatten(input => o.value:"columns") c
where a.query_start_time >= dateadd('day', -7, current_timestamp())
limit 100;
```

```sql
-- 2. Object-level dependency graph — từ view/task definition, có sẵn
select referencing_object_domain,
       referencing_object_name,
       referenced_object_domain,
       referenced_object_name
from snowflake.account_usage.object_dependencies
where referencing_object_database = 'ANALYTICS'
order by 1, 2;
```

```bash
# 3. Lineage trong dbt, không cần catalog: dựng graph từ manifest
jq -r '.parent_map | to_entries[] | select(.value|length>0)
       | "\(.value[0]) -> \(.key)"' target/manifest.json | head -40

# 4. UI miễn phí
dbt docs generate && dbt docs serve --port 8080
```

Bốn thứ này cho tôi **~90% giá trị của Alation với 0 đồng**: column-level read lineage từ `ACCESS_HISTORY`, dependency graph từ `OBJECT_DEPENDENCIES`, model lineage từ `manifest.json`, UI từ `dbt docs`. Cái Alation thêm mà tôi không tự làm được: **glossary gắn với người nghiệp vụ**, stewardship có workflow, Popularity/Trust Score, và Policy Center cho compliance.

Nếu công ty không có license, tôi sẽ dựng **OpenMetadata** (Postgres + Elasticsearch, nhẹ hơn) hoặc **DataHub OSS** (mạnh hơn nhưng cần Kafka + GMS + Elasticsearch + Frontend — cần một người thật sự own hạ tầng). Cả hai đều ingest dbt từ `manifest.json`.

### 6.8 So sánh Alation vs DataHub vs OpenMetadata

| Tiêu chí | Alation | DataHub (OSS) | OpenMetadata |
|---|---|---|---|
| **Chi phí** | License doanh nghiệp — tôi **không thấy con số chính xác**, chỉ nghe Anand nói "6 chữ số/năm" cho quy mô này | OSS free; DataHub Cloud trả phí | OSS free; có bản cloud |
| **Mạnh nhất** | Business glossary + stewardship + workflow adoption | Lineage graph + search ở quy mô lớn, ingestion mạnh | All-in-one, cài nhanh, UI hiện đại, data quality tích hợp |
| **dbt ingestion** | `manifest.json` + `catalog.json` (synthetic lineage) | ✅ native | ✅ native |
| **Column-level lineage** | Từ `catalog.json` + QLI — tốt nhưng **phụ thuộc file** | ✅ mạnh nhất, hiển thị đẹp nhất | ✅ tốt |
| **Vận hành** | SaaS, gần như 0 việc | Nặng: Kafka + GMS + Elasticsearch + Frontend | Nhẹ hơn: Postgres + Elasticsearch + Airflow |
| **Cho team 5 người, không có platform team** | Quá nặng về license, nhưng business thích | Chỉ chọn nếu có 1 người own hạ tầng | **Chọn** |
| **Điểm yếu** | Giá; phụ thuộc chất lượng file metadata | Chi phí vận hành | Trẻ hơn, ecosystem nhỏ hơn |

Câu chốt: *"Alation bán cho **business**, DataHub/OpenMetadata bán cho **engineer**. Team 5 người không có platform team thì tôi chọn OpenMetadata."*

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"Tôi own phần governance phía dbt và glossary; phần OCF connector và license thì Anand lo — tôi nói rõ ranh giới đó khi phỏng vấn, vì bịa là chết ngay.

Sự cố của tôi: tháng 3, team Risk hỏi 'cột `net_revenue` trong `mart_revenue_daily` lấy từ đâu'. Tôi mở Alation — lineage trắng. Không phải lỗi Alation. Nguyên nhân: Alation cần **hai** file, `manifest.json` cho lineage mức bảng và `catalog.json` cho lineage mức cột. `catalog.json` chỉ sinh ra từ `dbt docs generate`, và bước đó **cần kết nối warehouse**. Tháng 12 tôi tối ưu CI từ 6 phút xuống 4 phút bằng cách comment bước đó đi, vì 'ai cần docs trong PR'. Tôi đã âm thầm phá lineage và không ai biết trong 3 tháng.

Nhưng nguyên nhân thứ hai sâu hơn: **62 trong 140 model dùng `select *`** hoặc `dbt_utils.star`, nên dù có `catalog.json`, dbt parser vẫn không biết danh sách cột. Tôi viết macro `mochi_star()` gọi `adapter.get_columns_in_relation` để expand cột ngay trong SQL compile — lineage cột có ngay từ manifest, không phụ thuộc catalog.

Fix đầy đủ: (1) tách `dbt docs generate` ra job nightly riêng (22:30, 4 phút) push cả 2 file, không nằm trong PR CI; (2) macro `mochi_star`, 62 model → 0 model dùng `select *`; (3) `check_metadata.py` fail PR nếu model tầng mart thiếu `owner`/`domain`/`description`, chạy 2 giây vì chỉ đọc manifest; (4) PII khai báo trong `schema.yml` rồi export ra `ops.pii_columns` để Alation đọc, không nhập tay 4.000 cột.

Trade-off của `mochi_star`: model dài hơn, PR diff ồn hơn, và khi nguồn thêm cột thì mart **không** tự có cột mới. Tôi thấy đó là điểm cộng — trước đó mart âm thầm có cột mới mà không ai biết, đó là rủi ro PII thật.

Kết quả đo được: lineage cột 78/140 → **140/140**; cột PII có `pii_category` 41% → **100%**; 34/38 mart model `certified`. Hối tiếc: 3 tuần đó team Risk tự truy vết tay, khoảng 36 giờ người, cho một việc mà Alation đáng lẽ làm trong 2 giây."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Lineage có 3 loại — anh phân biệt thế nào và loại nào tin được?"**

Ba loại, khác nhau về **bản chất** chứ không phải độ chính xác. (1) **Direct lineage từ QLI** — parse `QUERY_HISTORY`, phản ánh *thứ đã thực sự chạy*, kể cả ad-hoc `create table as select`; nhược điểm là trễ 24 h và **không thấy** bảng chưa từng bị query. (2) **Synthetic lineage từ dbt** — phản ánh *ý định thiết kế*, có ngay khi push, phủ cả bảng chưa ai dùng; nhược điểm là **không thấy** đường tắt (analyst copy data bằng tay) và chỉ đúng bằng chất lượng `manifest.json`. (3) **Manual lineage** trong Alation — người nhập tay, dùng cho BI report hoặc nguồn ngoài. Loại nào tin được: khi debug sự cố tôi tin **QLI**, vì nó là sự thật đã xảy ra; khi trả lời "dữ liệu này nên đến từ đâu" tôi tin **synthetic**. Và khi hai loại mâu thuẫn, đó là tín hiệu có người đang đi đường tắt — đúng thứ tôi muốn biết.

**Q2: "Anh đo governance bằng metric gì, đừng nói 'đã catalog bao nhiêu bảng'?"**

"Đã có trong catalog" là vanity metric. Tôi dùng 4 cái, tất cả đều query được: (1) **% model mart có `owner` + `description`** — enforce bằng `check_metadata.py` trong CI nên nó là 100% hoặc pipeline đỏ; (2) **% cột PII có `pii_category`** — 41% → 100%; (3) **lineage coverage** = số model có column-level lineage / tổng model — 78/140 → 140/140; (4) **adoption thật**: đếm số **search** và số **article view** trong Alation Analytics theo tuần, vì đó là thứ duy nhất cho biết người ta có dùng hay không. Cái (4) là quan trọng nhất và cũng khó nhất: nếu 6 tuần liền không ai search, catalog đang là nơi chôn metadata và tôi nên nói thật điều đó với sếp thay vì báo cáo "đã catalog 1.247 bảng".

**Q3: "Nếu công ty không có Alation, anh làm lineage thế nào?"**

Trước hết tôi nói rõ: **80% giá trị lineage nằm trong dữ liệu, không nằm trong tool.** Snowflake đã có sẵn column-level read lineage trong `ACCOUNT_USAGE.ACCESS_HISTORY` (`OBJECT_COLUMNS_ACCESSED`) và dependency graph trong `OBJECT_DEPENDENCIES`; dbt đã có `parent_map`/`child_map` trong `manifest.json` và UI trong `dbt docs serve`. Tôi dựng 4 thứ đó trước, mất khoảng 2 ngày. Sau đó nếu cần glossary + stewardship + UI cho business thì tôi chọn **OpenMetadata** (Postgres + Elasticsearch, cài trong 1 buổi) hơn **DataHub** (cần Kafka + GMS + Elasticsearch + Frontend, phải có người own), trừ khi công ty đã có Kafka và platform team. Cái tôi **không** làm được nếu không có tool: Policy Center cho compliance audit và workflow "ai duyệt term này" — nhưng đó là bài toán quy trình, có thể giải bằng GitHub PR + một bảng `ops.glossary` có review.

---

## [4] SỰ CỐ THẬT — Alation lineage trắng 3 tháng, team Risk tự truy vết 36 giờ

**Phát hiện qua đâu:** 04/03/2024, team Risk hỏi trong kênh `#data-help`: *"Cột `net_revenue` trong `mart_revenue_daily` lấy từ đâu, có đi qua bảng refund không?"* — họ đang audit GDPR và cần chứng minh nguồn gốc dữ liệu. Tôi trả lời "mở Alation, bấm vào cột là thấy". Họ trả lời: **"bấm vào không có gì."**

**Debug:**

```bash
# 1. Xác nhận phía Alation: bảng có, cột có, nhưng lineage cột trống
curl -s -H "Token: $ALATION_TOKEN" \
  "https://mochi.alationcloud.com/integration/v2/table/$TABLE_ID/lineage/" | jq '.lineage | length'
# 1   ← chỉ có chính nó, không có parent
```

```bash
# 2. Kiểm tra artifact dbt đã push lên S3
aws s3 ls s3://mochi-dbt-artifacts/prod/
# 2024-03-04  manifest.json   1.842.331 bytes
# (không có catalog.json)   ← ĐÂY
```

```bash
# 3. Vì sao thiếu: xem lịch sử workflow
git log --oneline -- .github/workflows/dbt-nightly.yml
# a91f0e2  2023-12-04  "ci: bỏ dbt docs generate để CI nhanh hơn (6m->4m)"
git show a91f0e2 -- .github/workflows/dbt-nightly.yml
# -      - name: dbt docs generate
# -        run: cd dbt && dbt docs generate --no-compile --target prod
# -      - name: upload artifacts
# -        run: aws s3 cp dbt/target/catalog.json s3://mochi-dbt-artifacts/prod/
```

```bash
# 4. Nguyên nhân tầng hai: kể cả có catalog.json thì 62 model vẫn không có cột
jq '[.nodes[] | select(.resource_type=="model")] | length' target/manifest.json      # 140
jq '[.nodes[] | select(.resource_type=="model" and (.columns|length)>0)]|length' \
   target/manifest.json                                                              # 78
grep -rl "select \*\|dbt_utils.star" dbt/models | wc -l                              # 62
```

**Root cause — 2 tầng, tầng 2 mới là tầng thật:**

1. **Tầng vận hành:** PR `a91f0e2` (04/12) comment bước `dbt docs generate` để CI nhanh hơn 2 phút. `catalog.json` — nguồn duy nhất của **column-level** lineage — không còn được push. Không ai notice vì lineage **bảng** vẫn còn (từ `manifest.json`), nên graph trông "có vẻ ổn".
2. **Tầng thiết kế:** 62/140 model dùng `select *` / `dbt_utils.star` → dbt parser **không biết** danh sách cột → `manifest.json` không có `columns` cho các model đó. Nghĩa là dù `catalog.json` có mặt, lineage cột của 62 model này vẫn phụ thuộc hoàn toàn vào file đó — một điểm chết duy nhất.

**Thiệt hại:** team Risk tự truy vết tay 3 tuần, **~36 giờ người**, audit GDPR trễ deadline nội bộ 11 ngày. Không mất tiền cloud, nhưng đây là sự cố đắt nhất về **niềm tin** — lần đầu tiên business hỏi và hệ thống trả lời sai.

**Fix (2 tuần):**
1. Ngày 1: job `dbt-nightly-docs` chạy 22:30, `dbt docs generate --no-compile`, push **cả** `manifest.json` + `catalog.json`. Đặt ngoài PR CI → không ảnh hưởng 4 phút.
2. Ngày 2–3: macro `mochi_star()` (mục 6.3), thay 62 model dùng `select *`. 62 → **0**.
3. Ngày 4: `check_metadata.py` vào CI: model tầng mart thiếu `owner`/`domain`/`description` → PR đỏ.
4. Tuần 2: `export_pii.py` → `ops.pii_columns` → Alation đọc; PII có `pii_category` 41% → **100%** (1.847 cột).
5. Tuần 2: monitor — lần này lỗi là **thiếu file**, không phải job fail, nên phải alert trên độ mới của file:

```sql
select artifact,
       uploaded_at,
       datediff('hour', uploaded_at, current_timestamp()) as hours_old
from ops.dbt_artifacts_manifest
where artifact in ('manifest.json', 'catalog.json')
  and datediff('hour', uploaded_at, current_timestamp()) > 26;
-- có dòng nào → alert Slack
```

**Bài học:** *Lineage chỉ tốt bằng metadata bạn push, và metadata bạn push chỉ tốt bằng cái bạn không tối ưu hoá đi.* Câu nói trong retro: "Chúng tôi tiết kiệm 2 phút CI mỗi PR, đổi lấy 36 giờ người và một audit trễ 11 ngày."

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **OCF (Open Connector Framework)** — cách Alation nói chuyện với Snowflake: connector Python chạy theo lịch, query `INFORMATION_SCHEMA`; nó chỉ lấy được **cấu trúc**, không lấy được lineage cột.
2. **Synthetic lineage** — lineage do mình *push* vào catalog (từ dbt/Airflow), khác direct lineage do Alation *parse* từ query log; nó phản ánh ý định thiết kế nên phủ được cả bảng chưa ai query.
3. **`catalog.json` vs `manifest.json`** — manifest từ `dbt parse` (không cần warehouse) cho lineage **bảng**; catalog chỉ từ `dbt docs generate` (cần warehouse) cho lineage **cột**; thiếu file thứ hai là lineage trắng.
4. **Stewardship** — gán người chịu trách nhiệm trả lời câu hỏi về dữ liệu, khai báo bằng `meta.owner` trong `schema.yml` chứ không nhập tay trong Alation.
5. **`ACCESS_HISTORY` / `OBJECT_DEPENDENCIES`** — lineage miễn phí có sẵn trong Snowflake; tôi dựng 4 thứ này trước khi ai đó mua tool, vì 80% giá trị lineage nằm ở dữ liệu, không ở UI.

---

## [6] WORK JOURNAL ENTRY

> **2024-03-07, Thứ Năm — ngày thứ 187**
>
> Hôm nay tôi phải nhìn thẳng: team Risk đã tự truy vết tay 3 tuần vì tôi tối ưu CI.
>
> Tháng 12, tôi tự hào khoe CI từ 6 phút xuống 4 phút trong standup. Không ai hỏi tôi bỏ cái gì. Tôi cũng không nói. Tôi comment 4 dòng YAML và cảm giác mình vừa làm điều đúng.
>
> Sáng nay tôi chạy `jq` trên manifest và thấy 78/140 model có cột. Tôi tưởng lỗi của Alation. Anand bình tĩnh nói: "Alation không bịa được metadata." Đúng. Nó chỉ vẽ cái tôi đưa.
>
> Nhục nhất là tầng thứ hai: 62 model dùng `select *`. Tôi viết `select *` suốt 4 tháng, mỗi lần vì nhanh. Không ai review vì nó trông vô hại. Nó không vô hại — nó làm mất column lineage, và nó có thể làm lộ cột PII mới mà không ai biết.
>
> Chiều nay tôi thay model đầu tiên bằng `mochi_star()`. PR diff 40 dòng thay vì 3. Tôi thấy nhẹ người.

---

## [7] CÂU HỎI NGƯỢC

> "Ai là **steward** của các glossary term bên anh/chị — DE hay người nghiệp vụ? Và có metric nào đo **adoption** của catalog (số search, số article view mỗi tuần), hay chỉ đo 'đã catalog bao nhiêu bảng'? Em hỏi vì ở dự án trước em từng báo cáo '1.247 bảng đã có trong catalog' và sếp hỏi lại: 'thế mấy tháng nay có ai vào xem không?' — lúc đó em không có số."

---
