# APPENDIX [A]–[E] — Mochi Data Platform Playbook

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · Phần cuối · dùng sau khi đã nạp 6 chủ đề.
> **Cách dùng:** [A] để kể lỗi (nhà tuyển dụng thích ứng viên biết mình sai gì) · [B] để kể thành tích theo STAR · [C] để không bịa · [D] để hỏi ngược · [E] để ôn nhanh 15 phút trước buổi phỏng vấn.
>
> **Thuật ngữ:** file này không có mục `[0]` riêng — từ điển theo từng chủ đề nằm ở đầu [file 01](01-snowflake-streams-tasks-dynamic-tables.md) → [file 06](06-alation-va-governance.md), và bản nén 40 keyword nằm ở mục [E] bên dưới.

---

## [A] BẢNG HỐI TIẾC — 12 lỗi rút từ 6 chủ đề

| # | Lỗi | Hậu quả (số cụ thể) | Cách fix | Bài học 1 dòng |
|---|---|---|---|---|
| 1 | 11 task CDC chạy 5 phút/lần trên **cùng** warehouse XS, `auto_suspend = 60` | Warehouse không bao giờ suspend → 24 credit/ngày = **$2.160/tháng** cho 40 phút query thật/ngày | Gộp thành 1 root task gọi procedure, interval 5'→15' cho bảng ít đổi → 8 → 2,6 credit/ngày | Chi phí task do **số lần resume**, không do thời gian query |
| 2 | Không đặt alarm trên `WriteProvisionedThroughputExceeded` vì "sợ nhiễu" | **842.000 event** mất, 3 giờ SLA realtime | 4 alarm: throttle, gap Incoming–Successful, `MillisBehindLatest`, `DeliveryToS3.DataFreshness` | Alarm không phải nhiễu — **im lặng** mới là nhiễu |
| 3 | Partition key = `store_id` (900 giá trị nhưng 3 mega-store chiếm 45%) | 1 shard nhận 1.480 rec/s → vượt cả 1.000 rec/s và 1 MB/s | `order_id` (7M giá trị/ngày) + reshard 12→24 + EFO | Partition key là chỗ **cân bằng tải**, không phải chỗ thể hiện ý định business |
| 4 | Để `ALTER TASK ... RESUME` nằm ngoài Terraform, trong script bash | Nâng provider → task bị recreate ở trạng thái SUSPENDED → **2 ngày** không consume stream, MERGE cứu hộ 41 triệu dòng / 47 phút | Post-apply assert `show tasks` không có `suspended` + monitor task state | Task suspended là **silent failure** — không lỗi, chỉ im |
| 5 | Để 380 dbt test ở `severity: warn` để pipeline xanh | 1,4 triệu dòng duplicate, doanh thu ảo **$680k**, phát hiện sau 2 ngày bởi con người | `severity: error` + `store_failures: true` cho 12 test critical | Test không có `severity: error` không phải test — **nó là ghi chú** |
| 6 | `unique_key = (order_id, line_no)` — dùng khoá do hệ nguồn sinh ra và tái sinh | Partial refund làm `line_no` đổi → MERGE insert thay vì update | Surrogate key từ business key `(order_id, product_id, line_type)` | `unique_key` phải là **business key bất biến** |
| 7 | Watermark incremental = `max(updated_at)` của **target** | Late-arriving data bị bỏ vĩnh viễn (p99.9 độ trễ = 51 giờ) | `_loaded_at` + lookback 3 ngày + dedupe `row_number()` | Watermark của **nguồn** ≠ watermark của target |
| 8 | Clustering key = `order_id` (7M giá trị/ngày) | `average_depth` **11,8** → automatic clustering **1.198 credit = $3.594/tháng**, và **không hiện** trong warehouse metering | `(order_date)` → `average_depth` 1,31, reclustering 95 credit | Clustering key cần cardinality **vừa phải** |
| 9 | Chỉ đọc `warehouse_metering_history` khi audit cost | Dashboard cost **mù**, mất 3 ngày mới tìm ra $8.634 | View `ops.cost_daily` union 5 bảng: metering + pipe + clustering + serverless_task + storage | Hoá đơn có **3 tờ**, và tờ thứ 2 không ai đọc |
| 10 | Comment `dbt docs generate` trong CI để CI 6 phút → 4 phút | `catalog.json` biến mất → column lineage trắng **3 tháng**, team Risk tự truy vết **36 giờ**, audit GDPR trễ 11 ngày | Job `dbt-nightly-docs` riêng 22:30 + monitor độ mới file > 26 h | Tối ưu hoá **là** một quyết định kiến trúc |
| 11 | `select *` trong 62/140 model | dbt parser không biết cột → column lineage phụ thuộc 100% vào `catalog.json`; cột PII mới lọt vào mart mà không ai biết | Macro `mochi_star()` dùng `adapter.get_columns_in_relation` → 62 → **0** | `select *` không vô hại — nó **xoá lineage** |
| 12 | PR "hotfix" đổi `--job-bookmark-option` trong `default_arguments` của Glue, không revert | 3 đêm reprocess 3 ngày dữ liệu = **$800** + full-refresh 2 mart 41 phút | `validation` block khoá biến + override argument cho **1 run** | Bookmark là **state**, không phải config |

**3 lỗi nhỏ hơn (nếu bị hỏi thêm, kể được):**
- `dbt run` rồi `dbt test` riêng thay vì `dbt build` → model downstream chạy trên bảng chưa test.
- Apply Terraform tay lúc 11h đêm, chưa có DynamoDB lock → state lệch 3 resource, phát hiện sau 2 ngày.
- Đặt `suspend_immediate` ở 100% → kill dbt run giữa chừng lúc 2h sáng; từ đó để 110%.

**Câu tổng kết nếu được hỏi "lỗi lớn nhất của anh là gì":**
> "Không phải một lỗi kỹ thuật, mà là một **tư duy**: tôi tối ưu cho 'pipeline xanh' thay vì 'hệ thống đúng'. Ba lỗi nặng nhất của tôi — `severity: warn`, bỏ `dbt docs generate`, không đặt alarm Kinesis — đều là cùng một tư duy đó, và cả ba đều làm mọi thứ **trông ổn** trong khi thực tế không ổn."

---

## [B] 5 STAR STORIES

### B1. Pipeline phức tạp nhất — 4 giờ → 25 phút

**Situation:** Mochi có 50 bảng nguồn, 2 TB/ngày batch và ~5.000 events/giây streaming, nhưng batch chạy **4 giờ** — vượt SLA 07:00 của team Finance khoảng 90 phút mỗi ngày.
**Task:** Tôi được giao thiết kế lại toàn bộ tầng ingestion + transform, mục tiêu dưới 1 giờ, không tăng chi phí.
**Action:** Tôi bỏ hướng "full reload mỗi đêm". DMS `full-load-and-cdc` → S3 (partition `dt=/hour=`) → Glue convert Parquet → Snowpipe `AUTO_INGEST` → `raw`, rồi dbt incremental với `unique_key` là surrogate key và lookback 3 ngày theo `_loaded_at`. CDC trong warehouse dùng Stream + Task thay vì Dynamic Table vì **8 bảng dimension cần SCD2** (trong 14 bảng CDC). Orchestration đẩy lên MWAA một DAG duy nhất: DMS → Glue → dbt → publish, toàn bộ hạ tầng bằng Terraform.
**Result:** 4 giờ → **25 phút** (−89%). Chi phí Snowflake $15k → $9,75k (−35%). Sáu tháng cuối (trong 13 tháng dự án) không có sự cố **P1** nào (P1 = mất data hoặc sai số Finance). Bài học lớn nhất: **thời gian batch phần lớn nằm ở việc đọc lại dữ liệu cũ**, không nằm ở compute — nên incremental + lookback đúng có ROI cao hơn mọi lần tăng warehouse size.

---

### B2. Sự cố production — hot shard mất 842.000 event

**Situation:** 06:20 ngày 08/11/2023, partition key `store_id` khiến một shard Kinesis nhận 1.480 rec/s — vượt cả trần 1.000 rec/s và 1 MB/s. `ProvisionedThroughputExceededException` bắt đầu, producer bỏ record sau 3 lần retry.
**Task:** Không ai biết cho tới 09:12 khi `dbt source freshness` fail. Tôi phải vừa chặn mất dữ liệu, vừa backfill, vừa đảm bảo không tái diễn.
**Action:** Tôi đối chiếu `IncomingRecords` với `SuccessfulRecords` để đo lượng mất (**842.000**), xác định 96% throttle nằm ở `shardId-000000000004`. Fix theo thứ tự: đổi partition key sang `order_id` bằng feature flag 10%→50%→100% trong 40 phút, reshard 12→24, bật enhanced fan-out cho consumer Lambda để không tranh 2 MB/s với Firehose. Backfill 842k event từ RDS qua DMS vào prefix riêng rồi `COPY INTO` trực tiếp, không qua pipe.
**Result:** Pipeline hồi phục 21:40 cùng ngày. Tôi thêm 4 CloudWatch alarm và một script "hash distribution test" chạy trên 1 ngày dữ liệu thật — shard nóng nhất > 2× trung bình thì block release. Từ đó tới cuối dự án không tái diễn. Hối tiếc: tuần trước tôi đã **nhìn thấy** spike throttle nhỏ và chọn không đặt alarm vì "sợ nhiễu".

---

### B3. Thuyết phục stakeholder — cắt quyền ad-hoc của team Analytics

**Situation:** Sau cú cost spike $15k → $23k, một trong ba nguyên nhân là team Analytics chạy 60 query ad-hoc/ngày trên `TRANSFORM_L` (8 credit/giờ) vì không có warehouse nào khác được cấp quyền. Fix của tôi là tạo `ADHOC_S` (2 credit/giờ, `statement_timeout 300`) và `revoke` quyền trên `TRANSFORM_*`.
**Task:** Priya, Analytics Engineer, phản đối đúng lý: query của cô sẽ chậm hơn 2–3 lần, và dashboard của Finance sẽ trễ.
**Action:** Tôi không tranh luận bằng cảm tính. Tôi dựng một dashboard liệt kê 30 ngày query của team cô: **% query chạy dưới 60 giây là 91%**, và 9% còn lại là những query không ai từng mở lại. Tôi đề xuất 3 điều: (1) mọi query < 60 giây chạy trên `ADHOC_S` gần như không chậm hơn; (2) query nặng thì tag `QUERY_TAG` và tôi cấp quyền `TRANSFORM_M` theo case; (3) cam kết review lại sau 30 ngày.
**Result:** Priya đồng ý trong một buổi họp 30 phút. Sau 30 ngày: **0** ticket phàn nàn, tiết kiệm **$1.740/tháng**, và cô tự phát hiện 3 dashboard đang query dữ liệu thô thay vì mart — sửa luôn. Bài học: người ta không phản đối thay đổi, người ta phản đối **thay đổi không có số liệu**.

---

### B4. Tranh luận với Architect — Stream+Task hay Dynamic Table

**Situation:** Anand muốn chuẩn hoá **toàn bộ** CDC bằng Dynamic Table vì "declarative, ít code, ít thứ phải vận hành". Tôi muốn Stream + Task. Cuộc tranh luận kéo 3 buổi, và tôi đã thua 1 phần.
**Task:** Chọn kiến trúc đúng cho 14 bảng CDC, không được làm hỏng yêu cầu SCD2 của team Risk.
**Action:** Tôi không nói "tôi thích". Tôi làm một **spike 2 ngày** trên 3 bảng đại diện và đo: (1) DT chỉ giữ trạng thái hiện tại → SCD2 phải tự viết snapshot bên ngoài, tức là vẫn cần Task/Scheduler; (2) DT refresh rơi vào FULL với 2 bảng có window function → đọc lại 6 TB/lần; (3) latency DT tối thiểu 1 phút, không đáp ứng được task 5 phút cho 4 bảng cần soft-delete. Tôi trình bày bằng đúng 3 con số đó.
**Result:** Chốt **hybrid**: Dynamic Table cho 6 model tầng mart (declarative, ít code — đúng ý Anand), Stream + Task cho 14 bảng CDC cần history. Cả hai bên đều phải nhượng bộ, và kết quả là kiến trúc tốt hơn cả hai phương án ban đầu. Bài học: tranh luận kiến trúc chỉ kết thúc khi có **số đo**, không phải khi có người mệt. Và: luôn có phương án thứ ba.

---

### B5. Học công nghệ mới nhanh — Kinesis enhanced fan-out trong 9 ngày

**Situation:** Sự cố hot shard cho tôi thấy tôi hiểu Kinesis ở mức "biết dùng `put_records`" chứ không hiểu throughput model. Tôi là người on-call cho hệ thống đó.
**Task:** Trong 9 ngày phải nắm đủ để (a) thiết kế lại partition key cho 5.000 events/s, (b) tự triển khai enhanced fan-out với KCL cho consumer cảnh báo realtime, (c) viết runbook để Ken trực thay được.
**Action:** Tôi học theo thứ tự cố tình "từ sự thật, không từ docs": đọc lại 3 trang pricing + quota trước (vì giới hạn là thứ giết mình), rồi tới `HashKeyRange` và cơ chế hash, rồi mới tới API. Tôi dựng một stream 2 shard ở dev, bắn dữ liệu tổng hợp để **tái hiện hot shard trong 15 phút**, rồi thử 3 phương án partition key và vẽ histogram. Với KCL, tôi dựng lease table DynamoDB, chạy 2 worker để thấy re-sharding hoạt động ra sao.
**Result:** Ngày thứ 9 tôi demo được: hot shard tái hiện → fix → verify, và viết runbook 2 trang mà Ken dùng để trực thay tôi tuần sau. Chi phí học: $14 tiền Kinesis dev. Tôi cũng viết script hash distribution test, sau này thành bước bắt buộc trong design review. Bài học: cách học nhanh nhất một dịch vụ AWS là **đọc trang quota trước trang API**.

---

## [C] 10 CÂU BẪY + CÁCH TRẢ LỜI AN TOÀN

### 5 câu thần chú chuyển hướng (học thuộc)

1. **"Tôi không trực tiếp làm phần đó — anh Architect own. Nhưng tôi biết ở mức high-level là… và phần tôi own là…"**
2. **"Con số chính xác thì tôi không nhớ, nhưng tôi nhớ bậc độ lớn là… và tôi nhớ cách đo nó."**
3. **"Case đó tôi chưa gặp. Cách tôi sẽ tiếp cận là… bắt đầu bằng việc đo cái gì trước."**
4. **"Tôi muốn hỏi lại cho đúng: anh đang hỏi về X hay Y? Vì hai cái có câu trả lời khác nhau."**
5. **"Tôi không muốn bịa. Tôi tách thành hai phần: cái tôi chắc, và cái tôi chỉ suy luận."**

### 10 câu bẫy

| # | Câu bẫy | Trả lời an toàn |
|---|---|---|
| 1 | "Anh dùng hàm `SYSTEM$STREAM_STALE` để check stream đúng không?" | "Tôi không chắc hàm đó tồn tại. Cách tôi **chắc chắn** dùng được là `show streams` và đọc cột `stale` / `stale_after`; ngoài ra `system$stream_has_data` để check còn delta. Nếu anh có hàm khác thì em muốn học." |
| 2 | "Provider Snowflake anh pin version nào, chính xác?" | "`~> 0.95`, tôi không nhớ patch number. Điều tôi nhớ là việc nâng version đã force-recreate task và đó là gốc sự cố của tôi." |
| 3 | "Cấu hình `alation_conf` của OCF connector gồm key gì?" | "Phần đó Anand own, tôi không cấu hình. High-level tôi biết: network access, warehouse, credential lưu trong Alation, extraction scope. Phần tôi own là metadata phía dbt." |
| 4 | "Anh có tự cài Alation hay chỉ dùng?" | "Chỉ dùng, và chỉ own phần dbt/glossary. Tôi nói rõ ranh giới để anh không đánh giá tôi sai chỗ." |
| 5 | "Anh có biết Snowflake bill theo giây hay theo phút không?" → bẫy vì câu trả lời là "theo giây **nhưng** min 60s" | "Bill theo giây, nhưng **tối thiểu 60 giây mỗi lần resume** — và chính cái minimum đó mới là thứ quyết định hoá đơn của tôi." |
| 6 | "Anh có viết Terraform provider không?" | "Không. Tôi dùng nó, gặp giới hạn và workaround quanh nó (post-apply assert, `ignore_changes`, `import` block). Viết provider là việc khác hẳn." |
| 7 | "Anh có dùng Elementary / dbt model lineage để thay Alation không?" | "Tôi chưa dùng Elementary. Cái tôi dùng là `manifest.json` + `parent_map` + `dbt docs serve`, và Snowflake `ACCESS_HISTORY`. Nếu có Elementary, tôi sẽ thay phần alerting chứ không thay glossary." |
| 8 | "Anh lead team mấy người?" | "Tôi không lead chính thức — team có 1 Architect + 3 DE. Tôi own mảng ingestion + cost và mentor 1 bạn mới về dbt/CI. Tôi không muốn nói quá." |
| 9 | "Nếu tôi nói SLA của bọn tôi là 30 giây, anh làm gì?" | "Thì kiến trúc phải đổi: bỏ chặng S3, dùng Snowpipe Streaming hoặc direct write. Tôi đã đề xuất việc đó và bị từ chối vì SLA thật là 5 phút — nên câu trả lời phụ thuộc **SLA của anh**, và tôi muốn biết con số đó trước khi vẽ kiến trúc." |
| 10 | "Anh có sẵn sàng làm lại từ đầu không? Code cũ của bọn tôi hơi lộn xộn." | "Có, nhưng tôi sẽ không bắt đầu bằng refactor. Tôi bắt đầu bằng việc đo: cái gì đang đau nhất, ai đang bị ảnh hưởng, và cái gì **không** được phép vỡ. Ở dự án trước, việc đầu tiên tôi làm không phải là viết code mà là dựng `ops.cost_daily`." |

---

## [D] 10 CÂU HỎI NGƯỢC NÊN HỎI

> Chọn 4–5 câu, đừng hỏi cả 10. Câu hỏi ngược **hay** là câu mà câu trả lời của họ cho bạn biết mình có nên nhận việc hay không.

### Về kiến trúc & quyết định

1. **"Transform layer của bên anh/chị là stateful (stream + task, tự quản offset) hay declarative (dynamic table)? Ai own chi phí của việc warehouse bị đánh thức 288 lần/ngày — DE hay platform team?"**
   *Vì sao senior:* cho thấy bạn biết chi phí và quyền quyết định thường nằm ở hai chỗ khác nhau.

2. **"SLA thật của lớp ingestion là bao nhiêu — 30 giây, hay 5 phút? Vì câu trả lời đổi hẳn kiến trúc (Snowpipe Streaming vs Firehose → S3 → Snowpipe)."**
   *Vì sao senior:* bạn không vẽ kiến trúc trước khi biết con số.

3. **"Có chỗ nào trong pipeline hiện tại mà nếu **không** ai chạm vào trong 6 tháng thì nó sẽ vỡ, nhưng hiện tại không ai own không?"**
   *Vì sao senior:* câu này tìm ra technical debt thật, không phải debt trên slide.

### Về chất lượng & vận hành

4. **"Khi dbt test fail thì pipeline **dừng** hay chỉ **alert**? Team thấy pipeline đỏ liên tục là bình thường, hay đó là sự kiện phải xử lý trong ngày?"**
   *Vì sao senior:* hỏi về văn hoá, không hỏi về tool.

5. **"On-call cho data platform được tổ chức thế nào? Khi 2 giờ sáng pipeline chết, ai là người đầu tiên nhận page — DE, hay một team SRE?"**
   *Vì sao senior:* câu trả lời quyết định chất lượng cuộc sống của bạn.

6. **"Anh/chị có metric nào cho **data quality** ngoài 'pipeline chạy xong không' — ví dụ volume anomaly, freshness, hay số cột PII chưa được tag?"**
   *Vì sao senior:* phân biệt team "chạy được" và team "đúng".

### Về governance & tổ chức

7. **"Ai là steward của glossary — DE hay người nghiệp vụ? Và có metric **adoption** của catalog (số search/tuần) hay chỉ đếm 'đã catalog bao nhiêu bảng'?"**
   *Vì sao senior:* hầu hết công ty chỉ đếm bảng. Người hỏi được câu này đã từng thấy catalog chết.

8. **"Ai own Terraform state cho Snowflake, và có ai **review plan** trước khi apply, hay apply tự động sau merge?"**
   *Vì sao senior:* đây là câu hỏi về an toàn, và nó cho bạn biết bạn sẽ có đồng minh hay không.

### Về vai trò của bạn

9. **"Trong 6 tháng đầu, thành công của vị trí này được đo bằng gì? Là 'pipeline chạy ổn', hay có một con số cụ thể như giảm cost hay giảm thời gian batch?"**
   *Vì sao senior:* buộc họ nói ra kỳ vọng thật, và cho bạn cơ sở để review lương sau này.

10. **"Điều gì ở team hiện tại anh/chị **không** muốn thay đổi, kể cả khi có người mới đề xuất?"**
    *Vì sao senior:* câu này hay nhất trong danh sách — nó cho bạn biết đâu là vùng cấm, và người trả lời thật thà sẽ nói cho bạn nghe về văn hoá thật của team.

---

## [E] CHEAT-SHEET — 40 KEYWORD XUYÊN 6 CHỦ ĐỀ

> Định nghĩa "theo cách Minh hiểu khi làm dự án", không phải định nghĩa sách giáo khoa.

### Snowflake CDC — Streams / Tasks / Dynamic Tables (1–8)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 1 | **Stream offset** | Con trỏ `begin_version` vào lịch sử bảng; chỉ advance khi **commit DML tiêu thụ stream** — đọc không làm mất data, rollback không làm mất data. |
| 2 | **`METADATA$ACTION` / `ISUPDATE`** | Một UPDATE hiện ra thành 2 dòng (DELETE cũ + INSERT mới); `ISUPDATE` cho biết cặp đó là một update, dùng để lọc. |
| 3 | **Append-only stream** | Stream trên bảng insert-only; rẻ và nhanh hơn standard stream — tôi dùng cho clickstream, không dùng cho master data. |
| 4 | **Task DAG** | Root task có `schedule`, task con chỉ có `AFTER`; task tạo ra là **SUSPENDED**, phải `alter task ... resume`. |
| 5 | **`SYSTEM$STREAM_HAS_DATA`** | Chỉ đọc offset, không consume, không tốn warehouse credit; **không** thay thế được việc task phải resume. |
| 6 | **`SUSPEND_TASK_AFTER_NUM_FAILURES`** | Task tự suspend sau N lần fail — nghĩa là tự tắt pipeline, nên phải có monitor riêng. |
| 7 | **`stale_after`** | Mốc stream sẽ chết nếu không ai consume (= retention + extension); tôi coi là deadline và alert khi còn < 48 giờ. |
| 8 | **Dynamic Table `TARGET_LAG`** | Cam kết **freshness tối đa**, không phải schedule; tối thiểu 1 phút, downstream phải >= upstream. |

### Cost (9–14)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 9 | **60-second minimum** | Mỗi lần warehouse resume mất tối thiểu 60 giây credit — chi phí workload rời rạc do **số lần resume**, không do thời gian query. |
| 10 | **Warehouse uptime** | Đơn vị thật của hoá đơn; mọi dashboard cost tính theo `total_elapsed_time` đều đang nói dối. |
| 11 | **`average_depth`** | Số micro-partition trung bình phải quét để lấy trọn 1 giá trị clustering key; 1,0–1,5 tốt, 11,8 là tôi đã ném $3.600/tháng. |
| 12 | **`automatic_clustering_history`** | Bảng chứa credit của auto clustering — **không** nằm trong warehouse metering; đó là lý do dashboard cost của tôi từng mù. |
| 13 | **`suspend` vs `suspend_immediate`** | `suspend` chỉ chặn query mới; `suspend_immediate` kill query đang chạy (và kill luôn dbt run của bạn lúc 2h sáng). |
| 14 | **Pruning (`partitions_scanned / total`)** | Tỷ lệ partition phải đọc; cao nghĩa là vấn đề clustering/filter, **tăng size warehouse không giúp gì**. |

### dbt (15–22)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 15 | **`is_incremental()`** | Cờ "đang chạy trên bảng có sẵn"; nó **không** đảm bảo logic đúng — mọi thứ trong block đó là trách nhiệm của mình. |
| 16 | **`unique_key`** | Phải là **business key bất biến**; dùng khoá do hệ nguồn sinh ra (`line_no`) là tự tạo duplicate. |
| 17 | **Lookback** | Số ngày đọc lại quá khứ để không mất late-arriving; là **chi phí mua an toàn**, không phải miễn phí. |
| 18 | **`_loaded_at`** | Timestamp lúc data **vào** warehouse (ingestion sinh ra) — đúng để làm watermark; `updated_at` của business thì không. |
| 19 | **`severity: warn`** | Cách team tự lừa mình; warn = dữ liệu sai mà không ai biết, và tôi đã trả $680k doanh thu ảo vì nó. |
| 20 | **`store_failures`** | Lưu dòng fail vào bảng để query lại — không có nó thì bạn phải tự viết SQL tìm dòng trùng lúc đang cháy. |
| 21 | **`state:modified+` / `--defer`** | Chỉ build cái lệch so với prod manifest, upstream không đổi thì trỏ về prod — CI 38 phút → 6 phút. |
| 22 | **Snapshot SCD2** | SCD2 do dbt quản lý state; chỉ đúng khi `updated_at` đáng tin, `check` strategy là lưới an toàn khi không tin được. |

### Kinesis / Firehose / Snowpipe (23–29)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 23 | **1 MB/s – 1.000 rec/s per shard** | Trần write của mỗi shard; luôn tính cả hai và lấy `max()` — **records/s** mới là thứ giết tôi, không phải MB. |
| 24 | **Partition key hash / `HashKeyRange`** | `MD5(key)` map vào dải băm, không phải modulo; reshard đổi mapping nên **ordering theo key không được bảo đảm**. |
| 25 | **Enhanced fan-out** | Thuê riêng 2 MB/s cho một consumer (~$0,015/consumer-shard/giờ); giải quyết **read**, tăng shard giải quyết **write**. |
| 26 | **`MillisBehindLatest`** | Độ trễ của consumer theo shard; tăng lệch ở **một** shard là dấu hiệu hot shard, tăng đều là đói tài nguyên. |
| 27 | **Buffer hints (60s / 5MB)** | Firehose ghi khi chạm **một trong hai**; hạ xuống làm latency tốt hơn nhưng đẻ nhiều file nhỏ → đắt Snowpipe. |
| 28 | **Snowpipe 60-giây minimum** | Mỗi lần load file tính tối thiểu 60 giây compute → số **file** quan trọng hơn số **dòng**; tôi đẩy buffer lên 128 MB. |
| 29 | **`AUTO_INGEST` + SQS notification** | Snowflake tự tạo queue, bạn trỏ bucket notification vào ARN đó; `purge = false` để còn file mà replay. |

### IaC / Orchestration (30–35)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 30 | **State lock (DynamoDB `LockID`)** | Hàng rào chống 2 người apply cùng lúc; thiếu nó thì state lệch mà `plan` vẫn "sạch" — lỗi tệ nhất vì không có tín hiệu. |
| 31 | **Drift** | Khác biệt state ↔ thực tế; với Snowflake có 3 thứ `plan` **không bao giờ** thấy: task resume/suspend, grant tay, `alter` bằng tay. |
| 32 | **Post-apply assert** | Một dòng `grep` trên `show tasks` sau apply — biến silent failure thành pipeline đỏ; rẻ nhất trong mọi biện pháp. |
| 33 | **Glue bookmark** | Con trỏ "đã xử lý file nào", gắn với tên job; nó là **state**, nên đổi default argument = đổi hành vi mọi lần chạy tương lai. |
| 34 | **`external_id` / OIDC** | `external_id` chống confused-deputy (chỉ có sau khi integration tồn tại → apply 2 phase); OIDC để không lưu static AWS key. |
| 35 | **Ranh giới orchestrator** | Tasks cho việc *trong* warehouse (event-driven), Airflow cho việc *xuyên* hệ thống (time-driven) — dùng lẫn là 2 nguồn sự thật về giờ. |

### Governance / Lineage (36–40)

| # | Keyword | Nghĩa theo cách tôi hiểu |
|---|---|---|
| 36 | **OCF (Open Connector Framework)** | Cách Alation đọc Snowflake: connector Python chạy theo lịch, query `INFORMATION_SCHEMA`; chỉ lấy **cấu trúc**, không lấy lineage cột. |
| 37 | **`manifest.json` vs `catalog.json`** | Manifest (`dbt parse`, không cần warehouse) → lineage **bảng**; catalog (`dbt docs generate`, cần warehouse) → lineage **cột**. Thiếu file 2 = lineage trắng. |
| 38 | **Synthetic vs direct lineage** | Synthetic = mình push (dbt), phản ánh **ý định**; direct = Alation parse query log, phản ánh **đã chạy**. Mâu thuẫn giữa hai loại = có người đi đường tắt. |
| 39 | **Stewardship** | Người chịu trách nhiệm **trả lời câu hỏi** về dữ liệu; khai báo bằng `meta.owner` trong `schema.yml`, không nhập tay trong Alation. |
| 40 | **`ACCESS_HISTORY` / `OBJECT_DEPENDENCIES`** | Lineage miễn phí có sẵn trong Snowflake (`OBJECT_COLUMNS_ACCESSED` cho column-level); 80% giá trị lineage nằm ở dữ liệu, không ở UI. |

---

## Cách dùng cheat-sheet này trong 15 phút cuối trước buổi phỏng vấn

1. **Đọc 40 keyword, che cột phải** — tự nói định nghĩa. Cái nào không nói được thì đó là chủ đề bạn sẽ bị hỏi sâu.
2. **Nhớ 5 con số này, đủ để tạo ấn tượng "có làm thật":** `$3/credit`, `60 giây minimum`, `1.000 rec/s mỗi shard`, `842.000 event`, `4 giờ → 25 phút`.
3. **Chuẩn bị sẵn 1 câu "tôi đã sai"** (lấy từ bảng [A]) — nhà tuyển vấn tin người kể được lỗi của mình hơn người kể toàn thành tích.
4. **Chọn 4 câu trong [D]** và viết ra giấy, đừng đọc từ màn hình.
5. **Nếu bị hỏi cái bạn không biết:** dùng câu thần chú số 5 trong [C] — *"Tôi không muốn bịa. Tôi tách thành hai phần: cái tôi chắc, và cái tôi chỉ suy luận."* Đây là câu duy nhất trong toàn bộ tài liệu này mà tôi khuyên học **nguyên văn**.
