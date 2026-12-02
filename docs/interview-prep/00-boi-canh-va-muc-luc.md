# MOCHI DATA PLATFORM — PLAYBOOK PHỎNG VẤN

**Người kể:** Minh — Senior Data Engineer, 13 tháng dự án (Sep 2023 → Sep 2024).
**Mục đích:** người phỏng vấn vị trí tương đương có thể kể lại chi tiết như chính mình đã làm.
**Cách dùng:** mỗi file = 1 chủ đề, gồm đúng 7 phần — `[0]` **từ điển nhanh** (service & keyword của chủ đề, đọc trước) · `[1]` cơ chế thật · `[2]` câu nói mẫu · `[3]` 3 câu hỏi đào sâu · `[4]` sự cố thật · `[5]` 5 keyword · `[6]` work journal · `[7]` câu hỏi ngược.
**Đọc trước tiên:** file **[N] Kiến thức nền tảng AWS + Snowflake** → [00-kien-thuc-nen-tang-aws-snowflake.md](00-kien-thuc-nen-tang-aws-snowflake.md). File này dùng khung **4 phần** (Snowflake internals → AWS ingestion/streaming → tư duy hệ phân tán → bảng đối chiếu), **không** theo khung 7 phần, vì nó là file tra cứu **cơ chế + bẫy** chứ không phải file kể chuyện. Đọc xong thì sang file **0 — [Giới thiệu dự án & kiến trúc](00a-gioi-thieu-du-an-va-kien-truc.md)**, là bản kể "dự án này làm gì, data từ đâu, kiến trúc ra sao" + 12 câu hỏi general; 6 file sau chỉ là đào sâu từng mảng của bản đồ đó.

---

## Bối cảnh cố định (không thay đổi giữa các chủ đề)

- **Stack:** AWS (Glue, Kinesis Data Streams, Firehose, Lambda, RDS Postgres, DynamoDB, S3, DMS, MWAA Airflow) + Snowflake Enterprise + dbt Core + Alation + Terraform
- **Scale:** 50 bảng nguồn · 2 TB/ngày batch · ~5.000 events/giây streaming
- **Team:** 1 Data Architect · 3 Data Engineer (Minh + 2) · 1 Analytics Engineer
- **Snowflake:** 3 warehouse (XS dev, M batch, L heavy transform) · ~$15k/tháng
- **Kết quả:** pipeline 4h → 25 phút · cost giảm 35% · **0 sự cố P1** (P1 = mất data hoặc sai số Finance) trong 6 tháng cuối
- **5 sự cố đã trải qua:** duplicate dbt 2 ngày · Kinesis hot shard mất 3h event · Snowflake cost spike $23k · Alation lineage thiếu metadata · Glue bookmark reprocess 3 ngày tốn $800
- **Sự cố mở màn (kể trước 5 cái trên):** batch 4h trượt SLA Finance 90 phút/ngày suốt 6 tháng — xem [file 0](00a-gioi-thieu-du-an-va-kien-truc.md), phần `[4]`
- **Đơn giá dùng xuyên suốt:** 1 credit = **$3** (Snowflake Enterprise on-demand). XS=1 · S=2 · M=4 · L=8 credit/giờ.

Nhân vật phụ (dùng khi kể cho tự nhiên): **Anand** — Data Architect; **Priya** — Analytics Engineer; **Ken** — DE thứ 2; **sếp Hà** — Engineering Manager.

---

## Mục lục

| # | File | Chủ đề | Trạng thái |
|---|---|---|---|
| **N** | [00-kien-thuc-nen-tang-aws-snowflake.md](00-kien-thuc-nen-tang-aws-snowflake.md) | **Kiến thức nền tảng AWS + Snowflake — cơ chế vận hành & bẫy thực tế** (4 phần: Snowflake internals · AWS ingestion/streaming/orchestration · tư duy hệ phân tán · bảng đối chiếu) | ✅ đủ 4 phần |
| **0** | [00a-gioi-thieu-du-an-va-kien-truc.md](00a-gioi-thieu-du-an-va-kien-truc.md) | **Giới thiệu dự án + kiến trúc tổng + 12 câu hỏi general** | ✅ đủ 7 phần |
| 1 | [01-snowflake-streams-tasks-dynamic-tables.md](01-snowflake-streams-tasks-dynamic-tables.md) | Snowflake Streams + Tasks + Dynamic Tables cho CDC | ✅ đủ 7 phần |
| 2 | [02-dbt-incremental-data-quality-cicd.md](02-dbt-incremental-data-quality-cicd.md) | dbt Incremental + Data Quality + CI/CD | ✅ đủ 7 phần |
| 3 | [03-kinesis-firehose-snowpipe.md](03-kinesis-firehose-snowpipe.md) | Kinesis + Firehose + Snowpipe end-to-end | ✅ đủ 7 phần |
| 4 | [04-snowflake-cost-optimization.md](04-snowflake-cost-optimization.md) | Snowflake Cost Optimization | ✅ đủ 7 phần |
| 5 | [05-iac-va-orchestration.md](05-iac-va-orchestration.md) | IaC + Orchestration | ✅ đủ 7 phần |
| 6 | [06-alation-va-governance.md](06-alation-va-governance.md) | Alation + dbt Lineage + Governance | ✅ đủ 7 phần |
| — | [90-appendix-a-to-e.md](90-appendix-a-to-e.md) | [A] Bảng hối tiếc 12 dòng · [B] 5 STAR stories · [C] 10 câu bẫy + 5 câu thần chú · [D] 10 câu hỏi ngược · [E] Cheat-sheet 40 keyword | ✅ đủ 5 phần |

---

## Bản đồ sự cố → chủ đề (dùng để trả lời chéo, rất ăn điểm khi phỏng vấn)

| Sự cố | Chủ đề | Thiệt hại cụ thể | Bài học 1 dòng |
|---|---|---|---|
| Batch 4h trượt SLA Finance 90 phút/ngày suốt 6 tháng | 0 | không mất tiền, nhưng 40 người chờ số mỗi sáng; 118' full-refresh + 96' đọc lại dữ liệu cũ | SLA không viết thành con số thì "chậm" trở thành trạng thái bình thường |
| Task bị recreate → SUSPENDED, stream không được consume 2 ngày | 1 | 41 triệu dòng dồn, MERGE cứu hộ 47 phút; stream còn 11 ngày trước khi stale | Task suspended là **silent failure** — alert trên "không có lần SUCCEEDED nào trong N giờ" |
| Duplicate `fct_order_lines` 2 ngày | 2 | 1,4 triệu dòng thừa, doanh thu ảo $680k | Test `severity: warn` không phải test — nó là ghi chú |
| Kinesis hot shard | 3 | 842.000 event mất, 3h SLA realtime | Partition key không phải chỗ thể hiện ý định business, nó là chỗ cân bằng tải |
| Cost spike $15k → $23k → $9,75k | 4 | +$8.640/tháng trong 1 tháng | Bill theo *thời gian warehouse thức*, không theo thời gian query chạy |
| Alation lineage thiếu metadata | 6 | 0 lineage cho 140 model, mất 3 tuần truy vết thủ công | Lineage chỉ tốt bằng metadata bạn viết |
| Glue bookmark reprocess 3 ngày | 5 | $800 tiền Glue + 3 ngày dữ liệu trùng | Bookmark là state, không phải config — phải nằm trong Terraform |

---

## 3 quy tắc giọng kể (áp dụng cho mọi file)

1. **Luôn có số.** Không "khá nhiều" — phải "842.000 event", "47 phút", "$2.160/tháng".
2. **Luôn có trade-off + hối tiếc.** Mỗi quyết định phải nêu cái mất, và 1 câu "điều tôi ước mình làm sớm hơn".
3. **Không bịa.** Nếu là phần của người khác: *"tôi không trực tiếp làm phần này, anh Architect phụ trách — nhưng tôi biết ở mức high-level là…"*.
