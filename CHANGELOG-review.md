# CHANGELOG — Review vòng 2: `CHỦ ĐỀ 0` + đồng bộ toàn playbook

**Phạm vi:** file mở đầu `docs/interview-prep/00a-gioi-thieu-du-an-va-kien-truc.md` + các file bị lệch số liệu so với nó.
**Nguyên tắc đã giữ:** không viết lại từ đầu, không đổi giọng văn "người thật đã làm", không xoá sự cố/bài học/trade-off nào, không thêm service mới vào sơ đồ, số nào không có dữ kiện thì **gắn `[CẦN TÁC GIẢ XÁC NHẬN]`** thay vì sáng tác.

---

## 0. Các quyết định đã chốt (đọc trước khi review diff)

| # | Vấn đề | Phương án đã chọn | Ghi chú |
|---|---|---|---|
| 1 | **Timeline dự án** (E) | **13 tháng: Sep 2023 → Sep 2024** | Prompt để `<FILL>` với đề xuất 13 tháng → chốt 13 tháng. **Không đổi ngày sự cố** nào trong file 01–06 (đổi ngày = bịa dữ kiện) ⇒ hệ quả thật: 5 sự cố rơi vào **tháng 3→7** của dự án, **6 tháng cuối (Apr–Sep 2024) không còn P1**. Đã ghi đúng như vậy ở `[3.4]`, không nói "rải đều 2–3 tháng/sự cố" vì điều đó trái với ngày trong repo. |
| 2 | **38 snapshot vs 8 SCD2** (C.2) | **Phương án 1** — 38 snapshot là tổng, trong đó **8 bảng dimension SCD2** | Nhưng nhãn "30 type-1" trong prompt **không tồn tại trong repo**: file 02 nói 30 snapshot dùng `strategy='timestamp'`, 8 dùng `strategy='check'`. Nên tôi ghi **"38 snapshot = 8 SCD2 lõi (`check`) + 30 snapshot (`timestamp`)"** — cùng phép tính 8 + 30 = 38, nhưng không tạo ra loại snapshot thứ ba không có trong dbt. Không mục nào khác trong repo ghi "38 snapshot" (các số 38 còn lại là CI 38 phút, 34/38 mart certified, số thứ tự bảng) ⇒ **không cần Phương án 2**. |
| 3 | **`catalog` schema** (G.1) | `catalog` là **schema riêng, nhỏ (4 bảng)**, nằm trong nhóm **master data 12 bảng** | Repo nói **3 replication task** ở 2 chỗ (`[0]` và `[1.3]` + ghi chú "chỉ có 3 DMS task") ⇒ giữ 3 task, sửa `[0]` "2 schema" → "3 schema (sales 22 + crm 8 + catalog 4)". **Không thêm node mới vào sơ đồ** (ràng buộc A.5) — node nguồn chỉ tách theo schema đúng như A.1 mô tả (`sales` / `crm+catalog`). |
| 4 | **Snowpipe file/ngày** (D.3) | **Giữ 600 / 1.440 + gắn `[CẦN TÁC GIẢ XÁC NHẬN]`** ở `[0]`, `[1.7]`, `[1.8]` | Prompt không fill `<Snowpipe target>` ⇒ theo D.3 bước 2 (không tự bịa số). Kèm công thức tính lại trong note (~1.000 archive + 500–1.500 alert + 200–400 batch ≈ **2.000–3.000**). Không đổi số vì file 03 (chủ đề Snowpipe) đang **suy ra** đúng 1.440/600 từ buffer 60 s/5 MB; đổi ở file 0 mà không đổi file 03 sẽ tạo mâu thuẫn mới. |
| 5 | **Scope `$9,75k`** (G.2) | **Snowflake-only** → thêm dòng tổng platform ~**$10,8k/tháng** | Thành phần lấy từ repo: MWAA ~$410 (file 05), Glue ~$238 + DMS ~$120 (đã có ở `[3.2]`), Kinesis ~$131 (`[1.7]`), S3 ~$140 (**tôi tự tính**: 3 ngày × 2 TB × ~$0,023/GB) → gắn cờ cho S3. |
| 6 | **"5 sự cố"** (G.6) | Giữ **"5 sự cố"** + liệt kê 5 sự cố **đúng tên trong repo** + nêu rõ sự cố **thứ 6** (file 01) | Prompt liệt kê "PII leak thiếu tag (file 06)" — **không có trong repo**; sự cố file 06 thật là **Alation lineage trắng 3 tháng / Risk tự truy vết 36 giờ**. Tên đã sửa cho khớp file 02/03/04/05/06. Sự cố file 01 (**Task SUSPENDED 2 ngày**) được nêu riêng để không "đếm thiếu" mà vẫn giữ con số 5 đã học thuộc. |
| 7 | **"RAW 50 bảng"** | Sửa thành **nguồn 50 / RAW 42 bảng vật lý** (34 DMS + 6 file + 2 event) | Hệ quả trực tiếp của G.5 (10 luồng event hạ cánh vào `RAW.EVENTS` + `RAW.EVENTS_ALERT`). Nếu để "RAW 50 bảng, 1:1" thì G.5 tự mâu thuẫn. Con số 42 là **phép cộng từ dữ kiện repo**, có ghi công thức ngay trong bài. |

---

## 1. File đã sửa — tổng quan

| File | Mục | Sửa gì (before → after) | Lý do |
|---|---|---|---|
| `00a-gioi-thieu-du-an-va-kien-truc.md` | `[0]`, `[1.1]`, `[1.3]`, `[1.4]`, `[1.5]`, `[1.7]`, `[1.8]`, `[2.1]`, `[3.1]`, `[3.2]`, `[3.4]`, `[4]`, `[5]` | xem chi tiết mục 2 | A→G |
| `00-boi-canh-va-muc-luc.md` | header, "Bối cảnh cố định" | "8 tháng (Sep 2023 → Apr 2024)" → "13 tháng (Sep 2023 → Sep 2024)" · "0 sự cố nghiêm trọng trong 6 tháng" → "**0 sự cố P1** (mất data/sai số Finance) trong 6 tháng cuối" | E + G.6 (định nghĩa P1), đồng bộ timeline toàn repo |
| `README.md` | dòng mô tả dự án | "8 tháng (Sep 2023 → Apr 2024)" → "13 tháng (Sep 2023 → Sep 2024)" | E |
| `01-snowflake-streams-tasks-dynamic-tables.md` | `[2]` bản kể | "trong đó 12 bảng cần soft-delete và SCD2" → "**8 bảng dimension cần SCD2** (nằm trong 14 bảng CDC)" | C (chặn SCD2 > bảng nguồn) |
| `90-appendix-a-to-e.md` | `[B] B1` | "vì 12 bảng cần soft-delete và SCD2" → "vì **8 bảng dimension cần SCD2** (trong 14 bảng CDC)" · "Sáu tháng sau không có sự cố nghiêm trọng nào" → "Sáu tháng cuối (trong 13 tháng dự án) không có sự cố **P1** nào" | C + E + G.6 |

---

## 2. Chi tiết thay đổi trong file 0 (theo mã mục A–G của yêu cầu)

### A. Sơ đồ `[1.4]` → Mermaid
- `flowchart TB`, **4 `subgraph`**: `SRC` (Nguồn dữ liệu) · `ING` (Mặt phẳng Ingestion) · `SFL` (Các tầng dữ liệu Snowflake) · `CTL` (Control Plane và Observability).
- **5 `classDef`** đúng mã màu yêu cầu (`source/batch/stream/store/control`) + `class` cho từng node **và** cho 2 subgraph (`class SRC source`, `class CTL control`).
- Node Firehose: `Firehose · Lambda transform nhẹ + Native Parquet Conversion + Dynamic Partitioning`.
- Node CURATED: `Stream + Task MERGE 14 bảng · dbt snapshot 8 SCD2`.
- Mũi tên nét đứt `MWAA -.->|chốt sổ 01:00| GLUE` và `MWAA -.->|chốt sổ 01:00| ANA` (= Glue + dbt); mũi tên `TASK_DT -->|event-driven| CUR`.
- **ASCII cũ giữ nguyên** trong `<!-- ASCII fallback: … -->` ngay dưới khối Mermaid (chỉ sửa 4 dòng cho khớp số mới: `crm(8)+catalog(4)`, Firehose, `dbt snapshot (8 SCD2 lõi + 30 timestamp)`, `RAW 1:1`).
- Thêm mục **"Đọc sơ đồ này đúng 3 điều"** (batch không chờ DAG · near real-time p50 2'20 / p95 4' / p99 6–7' · Task event-driven) — A.3.

### B. Batch vs latency & MWAA (B.1–B.3)
- `[1.3]`: thêm khối **"Câu chốt cho câu hỏi 'vậy data vào warehouse lúc nào?'"** với đúng câu yêu cầu (DMS CDC + Glue bookmark liên tục, 25–40 phút; MWAA 01:00 = chốt sổ cuối ngày, không phải lần duy nhất).
- `[1.4]`: 3 điều đọc sơ đồ nói rõ "**KHÔNG chờ DAG**" + Glue chạy incremental theo bookmark.
- `[1.8]`: **"DAG fail sau 30 giây ở sensor, retry 2 lần cách 5 phút"** → **`mode='reschedule'`, `poke_interval=60s`, `timeout=1800s` → task fail; `retries=2`, `retry_delay=5 phút`** + ghi chú "nếu SLA cho chờ lâu hơn thì `timeout=2700s` = 45 phút; tôi chọn 30 phút và giữ nhất quán".
- `[4]`: task `dms_export` → **`pos_export_wait`**; thêm note "đây là baseline **TRƯỚC khi có DMS** — `pos_export_wait` là chờ file CSV từ POS, không phải DMS". Bước fix 4 tách rõ "fail ở freshness ~30 giây" vs "sensor chờ 30 phút".

### C. Số bảng CDC & SCD2 (C.1–C.3)
- `[0]` CURATED: "SCD2 bằng dbt snapshot" → "**8 bảng dimension chạy `dbt snapshot` để SCD2**".
- `[0]` dbt: "38 snapshot SCD2" → "**38 snapshot** (= 8 SCD2 lõi `strategy: check` + 30 `strategy: timestamp`)".
- `[1.4]` (Mermaid + ASCII): "dbt snapshot (38 bảng SCD2)" → "**dbt snapshot 8 SCD2**" / "(8 SCD2 lõi + 30 timestamp)".
- `[1.5]` Curated: "Stream + Task, dbt snapshot" → "**Stream + Task (14 bảng CDC), dbt snapshot (8 bảng SCD2 + 30 snapshot `timestamp`)**".
- `[3.1]`: "14 bảng CDC (12 trong đó cần soft delete/SCD2)" → "**8 trong 14 là bảng dimension cần SCD2** … `dbt snapshot` với `strategy: check`".
- Bất biến giữ được: **8 (SCD2) ≤ 14 (CDC) ≤ 34 (Postgres)**.

### D. Điểm kỹ thuật (D.1–D.4)
- D.1 `[0]` Glue: bỏ "dedupe sơ bộ bằng **bookmark**" → bookmark = incremental read; **dedupe ở tầng SQL** (`QUALIFY row_number()` / `MERGE`).
- D.2 `[0]` Firehose: Lambda chỉ parse/enrich/lọc nhẹ; **Parquet bằng native format conversion của Firehose** + dynamic partitioning.
- D.3 Snowpipe: gắn `[CẦN TÁC GIẢ XÁC NHẬN]` ở `[0]`, `[1.7]` (bảng + note 2 ý), `[1.8]` + công thức tính lại (1.000 / 500–1.500 / 200–400 ⇒ 2.000–3.000).
- D.4 `[4]`: `extract(epoch from (end_date - start_date))` → **`datediff('second', start_date, end_date)`**; đã grep toàn repo: **không còn** `extract(epoch from` ở chỗ nào khác.

### E. Timeline
- `[2.1]`: "8 tháng" → "**13 tháng**"; "Sau 6 tháng:" → "**Sau 13 tháng, kết quả cuối:**" (giữ nguyên 4h→25 phút, $15k→$9,75k); "0 sự cố nghiêm trọng trong 6 tháng cuối" → "**0 sự cố P1** (mất data hoặc sai số Finance) trong 6 tháng cuối".
- `[3.4]`: thêm note **"5 sự cố đó rải thế nào trong 13 tháng?"** với ngày thật + kết luận trung thực (dồn ở nửa đầu, nửa sau im).
- `[4]` + `[6]`: giữ "ngày thứ 3 của dự án" và "6 tháng trước khi tôi vào" (đó là **trạng thái trước dự án**, không phải thời lượng dự án).

### F. `[5]` 5 keyword
Mỗi keyword giữ nguyên câu định nghĩa đầu tiên, thêm 3–4 câu: (1) cách hiểu khi làm dự án, (2) ví dụ/số từ chính Mochi, (3) cái đã trả giá. Không đổi tên keyword, không đổi thứ tự. Đã kiểm: 5/5 keyword đủ 4–5 câu.

### G. 6 fix
- **G.1** `catalog`: xem bảng quyết định #3 (sửa `[0]` RDS = 3 schema; `[1.3]` dòng 2 ghi "`crm` (8) + `catalog` (4)"; vẫn "3 replication task").
- **G.2** `[1.7]`: thêm note "$9,75k = Snowflake credit; tổng platform ~$10,8k/tháng (…)".
- **G.3** `[1.1]`: thêm note "**p99 ~ 6–7 phút**, chấp nhận vì Ops không query p99; muốn p99 < 5' phải bỏ chặng S3 (Snowpipe Streaming)". `[1.4]` mục 2 nhắc lại p99.
- **G.4** `[3.2]`: "Redshift spectrum ít compute tách rời hơn" → "**Redshift RA3 tách được compute/storage nhưng kém linh hoạt khi 3 workload khác giờ; Redshift Spectrum phù hợp query S3 hơn là workload chính**".
- **G.5** `[1.3]`: cột "Số bảng" của dòng event = **5 topic (10 luồng)**; bullet nói rõ **1 bảng `RAW.EVENTS` + 1 bảng `RAW.EVENTS_ALERT`**.
- **G.6** `[2.1]`: thêm câu liệt kê **5 sự cố kèm file** (02–06, tên sửa theo repo) + sự cố thứ 6 (file 01); `[2.1]` và `00-boi-canh` đổi sang **"0 sự cố P1"**.

---

## 3. `[CẦN TÁC GIẢ XÁC NHẬN]` — những chỗ KHÔNG tự sửa

1. **Snowpipe file/ngày (600 / 1.440)** — ở `[0]`, `[1.7]`, `[1.8]` và được **suy ra** trong file 03. Không khớp 5.000 evt/s × 1 KB = 5 MB/s. Công thức tính lại cho ra **~2.000–3.000 file/ngày** (3 lane). Cần số thật từ `pipe_usage_history` để chốt cặp `before → after`.
2. **S3 cost ~$140/tháng** — tôi tự tính (3 ngày × 2 TB × ~$0,023/GB). Không có trong hoá đơn/repo → cần xác nhận hoặc thay bằng số thật.
3. **Tỉ lệ `crm` 8 bảng / `catalog` 4 bảng** — lấy từ phương án G.1 trong yêu cầu (22 + 12 = 34 vẫn đúng), nhưng repo không ghi tách 8/4 ở đâu khác → xác nhận lại.
4. **"5 sự cố" vs 6** — repo có **6 sự cố** ở file 01–06 (file 01 = Task SUSPENDED 2 ngày) nhưng `[2.1]` và `00-boi-canh` đang đếm **5**. Tôi giữ "5" (để không phá câu học thuộc) và nêu sự cố thứ 6 ngay sau đó; **nếu tác giả muốn "6 sự cố"** thì phải sửa đồng thời: `[2.1]`, dòng "5 sự cố đã trải qua" trong `00-boi-canh`, và câu "kể trước 5 cái trên".
5. **Nhãn snapshot** — yêu cầu ghi "30 type-1", repo (file 02) chỉ có `strategy='timestamp'`. Tôi ghi theo repo. Nếu ý tác giả thật là type-1 thì **file 02 phải sửa trước**, không phải file 0.
6. **`$9,75k` có gồm Glue/DMS hay không** — tôi coi là **Snowflake-only** (khớp cách file 04 phân rã 5.000 → 2.620 credit + serverless + storage). Nếu thực tế $9,75k là tổng platform thì note G.2 phải xoá.
7. **End date "Sep 2024"** — suy ra từ 13 tháng (Sep 2023 + 12). Nếu dự án kết thúc tháng khác (ví dụ Oct 2024) thì sửa ở `README.md`, `00-boi-canh`, note `[3.4]`.

---

## 4. Xác nhận Mermaid đã verify

- **`mmdc` không có trong máy** (không có `node`/`npm`, cũng không có Python) ⇒ dùng **renderer Mermaid của `mermaid.ink`** (cùng bộ parser Mermaid) để verify qua HTTP.
- Cách làm: trích khối ` ```mermaid … ``` ` từ file 0 → base64url → `GET https://mermaid.ink/svg/<payload>`.

**Kết quả (bản cuối, sau khi thêm `class SRC source` + `class CTL control`):**

```text
urllen=4602
HTTP=200
HEAD=<svg id="mermaid-svg" width="100%" xmlns="http://www.w3.org/2000/svg"
      class="flowchart" style="max-width: 1385.0576171875px;"
      viewBox="4 4 1385.0576171875 2788" role="graphics-document document" …
=> PASS (render thành SVG, không lỗi parse)
```

- **Số node đúng bằng sơ đồ ASCII cũ**: 4 node nguồn (sales · crm+catalog · event · SFTP), 11 node ingestion (DMS · S3 batch · Glue · S3 parquet · Snowpipe batch · Kinesis · EFO/Lambda · Firehose · S3 events · Snowpipe event · S3 partner) — **2 Snowpipe** như ASCII và như `[1.3]` ("2 Snowpipe: 1 cho batch, 1 cho event"), nên nhánh SFTP → `partner/` **dùng chung pipe batch** (label "dùng chung pipe batch, stage riêng") thay vì thêm pipe thứ 3.

- Kiểm thủ công phần cấm: **không** có `(`, `)`, `[`, `]`, `"`, `|` bên trong node label; label đều nằm trong `["…"]`; ID node chỉ dùng `[A-Za-z0-9_]`; edge label nằm trong `|…|` và không chứa `|`.
- ASCII fallback còn nguyên: `<!-- ASCII fallback` (dòng 177) → `-->` (dòng 215).

---

## 5. Checklist tự kiểm

- [x] Mermaid render được (mermaid.ink HTTP 200 → SVG)
- [x] ASCII fallback còn (HTML comment, ngay dưới khối Mermaid)
- [x] Không có `(`, `)`, `[`, `]`, `"`, `|` chưa escape trong node label
- [x] Không còn `extract(epoch from …)` (đổi hết sang `datediff('second', …)`)
- [x] 38 vs 8 SCD2 xử lý theo **Phương án 1**, ghi rõ ở bảng quyết định #2
- [x] 600 / 1.440 gắn `[CẦN TÁC GIẢ XÁC NHẬN]` ở 3 vị trí + công thức tính lại
- [x] Timeline đồng bộ: `[2.1]`, `[3.4]`, `[4]`, `00-boi-canh`, `README`, `90-appendix [B1]`
- [x] `[5]` đủ 5 keyword, mỗi keyword 4–5 câu, giữ câu định nghĩa gốc
- [x] 6 fix G.1–G.6 đã áp dụng (G.1/G.2 có gắn cờ xác nhận)
- [x] `CHANGELOG-review.md` đã tạo (file này)
- [x] Không thêm service mới vào sơ đồ (4 subgraph chỉ chứa service đã có trong ASCII cũ)
- [x] Link nội bộ file 0 → `01…06`, `90-appendix`, `00-boi-canh`: đúng tên file thật trong repo
- [x] Số liệu chéo file 0 ↔ 01–06 ↔ 90: 50 bảng nguồn · 34 Postgres · 2 TB/ngày · 5.000 evt/s · 140 model · 380 test · 14 CDC · 8 SCD2 · 6 DT · 4h→25' · $15k→$9,75k · 12→24 shard · CI 38'→6' · 180 resource — **khớp**



**Không sửa** (đã kiểm tra và vốn đã khớp): `02-dbt…` (140 model/380 test/30+8 snapshot/0,3% trùng), `03-kinesis…` (p50 2'20, p95 4', 1.440/600, 12→24 shard, 0,3% duplicate), `04-snowflake-cost…` ($15k→$23k→$9,75k, $3.594 clustering, 3 tờ hoá đơn), `05-iac…` (180 resource, MWAA $410, ~$650 task, bookmark $800), `06-alation…` (140/140 lineage, 41%→100% PII, 34/38 certified).
