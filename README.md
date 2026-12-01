# AWS + Snowflake — Mochi Data Platform Playbook

Bộ tài liệu ôn phỏng vấn cho vị trí **Senior Data Engineer**, kể lại một dự án thật:
**Mochi Data Platform** — 13 tháng (Sep 2023 → Sep 2024), 50 bảng nguồn, 2 TB/ngày batch,
~5.000 events/giây streaming, Snowflake Enterprise + dbt Core + MWAA + Terraform + Alation.

> Repo này là **public** — tài liệu cá nhân dùng để luyện kể. Tên công ty, tên người và số liệu
> đều là hư cấu/mô phỏng, không phải tài liệu chính thức của khách hàng nào.

---

## Nội dung

Toàn bộ nội dung nằm trong [`docs/interview-prep/`](docs/interview-prep/), mỗi file = 1 chủ đề, đủ 8 phần:
`[0]` từ điển nhanh · `[1]` cơ chế thật · `[2]` câu nói mẫu · `[3]` câu hỏi đào sâu · `[4]` sự cố thật ·
`[5]` 5 keyword · `[6]` work journal · `[7]` câu hỏi ngược.

| # | File | Chủ đề |
|---|---|---|
| 0 | [00-boi-canh-va-muc-luc.md](docs/interview-prep/00-boi-canh-va-muc-luc.md) | Bối cảnh cố định + mục lục + bản đồ sự cố |
| **0a** | [00a-gioi-thieu-du-an-va-kien-truc.md](docs/interview-prep/00a-gioi-thieu-du-an-va-kien-truc.md) | **Giới thiệu dự án + kiến trúc tổng + 12 câu hỏi general** — đọc trước tiên |
| 1 | [01-snowflake-streams-tasks-dynamic-tables.md](docs/interview-prep/01-snowflake-streams-tasks-dynamic-tables.md) | Snowflake Streams + Tasks + Dynamic Tables cho CDC |
| 2 | [02-dbt-incremental-data-quality-cicd.md](docs/interview-prep/02-dbt-incremental-data-quality-cicd.md) | dbt Incremental + Data Quality + CI/CD |
| 3 | [03-kinesis-firehose-snowpipe.md](docs/interview-prep/03-kinesis-firehose-snowpipe.md) | Kinesis + Firehose + Snowpipe end-to-end |
| 4 | [04-snowflake-cost-optimization.md](docs/interview-prep/04-snowflake-cost-optimization.md) | Snowflake Cost Optimization |
| 5 | [05-iac-va-orchestration.md](docs/interview-prep/05-iac-va-orchestration.md) | IaC + Orchestration |
| 6 | [06-alation-va-governance.md](docs/interview-prep/06-alation-va-governance.md) | Alation + dbt Lineage + Governance |
| — | [90-appendix-a-to-e.md](docs/interview-prep/90-appendix-a-to-e.md) | Phụ lục: bảng hối tiếc · 5 STAR story · câu bẫy · câu hỏi ngược · cheat-sheet 40 keyword |

---

## Cách đọc

1. Bắt đầu ở file **0a** (kiến trúc tổng) — mọi file sau chỉ đào sâu một mảng của bản đồ đó.
2. Đọc `[0]` từ điển nhanh trước, rồi `[2]` câu nói mẫu, rồi `[3]` câu hỏi đào sâu.
3. Dùng `90-appendix` để tra nhanh trước buổi phỏng vấn (câu bẫy, STAR, keyword).

## 3 quy tắc giọng kể

1. **Luôn có số** — không "khá nhiều", phải "842.000 event", "47 phút", "$2.160/tháng".
2. **Luôn có trade-off + hối tiếc** — mỗi quyết định nêu cái mất, và 1 câu "ước gì làm sớm hơn".
3. **Không bịa** — phần của người khác thì nói rõ "anh Architect phụ trách, tôi biết ở mức high-level là…".

## Cấu trúc repo

```text
.
├── README.md
├── .gitignore
└── docs/
    └── interview-prep/   # 9 file markdown, tiếng Việt
```

## Ghi chú

- **Mochi** là tên hư cấu cho chuỗi bán lẻ F&B trong tài liệu; số liệu, tên người và tên hệ thống
  đều mang tính minh hoạ cho buổi phỏng vấn.
- Không chứa credential, connection string hay dữ liệu khách hàng — mọi secret đều là placeholder
  (`${{ secrets.* }}`, `arn:aws:iam::123456789012:...`).
