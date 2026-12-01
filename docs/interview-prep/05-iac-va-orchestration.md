# CHỦ ĐỀ 5 — IaC + Orchestration

> Thuộc bộ [Playbook Mochi Data Platform](00-boi-canh-va-muc-luc.md) · Chủ đề 5/6

## [0] TỪ ĐIỂN NHANH — Service & Keyword của chủ đề này

| Thuật ngữ | Là gì |
|---|---|
| **Terraform** | Infrastructure-as-Code: mô tả hạ tầng bằng file `.tf`, so sánh với thực tế rồi mới thay đổi. |
| **Provider** | Plugin nói chuyện với một API: `snowflakedb/snowflake`, `hashicorp/aws`. Version provider là thứ có thể **force-recreate** tài nguyên. |
| **Resource / Data source** | Resource = thứ Terraform **quản lý** (tạo/sửa/xoá); data source = thứ Terraform chỉ **đọc**. |
| **Module** | Nhóm resource đóng gói dùng lại (`modules/snowflake-raw`, `modules/aws-streaming`). |
| **State** | File JSON ghi mapping "khối code ↔ object thật". Không có state thì Terraform không biết cái gì đã tồn tại. |
| **Backend (S3) + DynamoDB lock** | State lưu trên S3 (có versioning) và khoá bằng bảng DynamoDB `LockID` để 2 người không apply cùng lúc. |
| **`plan` / `apply` / `-detailed-exitcode`** | `plan` = xem trước; `apply` = thực thi. `-detailed-exitcode` trả mã **2** khi có thay đổi → dùng để phát hiện **drift** trong CI. |
| **Drift** | Khác biệt giữa state và thực tế, do ai đó sửa bằng tay/UI. Với Snowflake có 3 loại `plan` **không bao giờ** thấy: task resume/suspend, grant tay, `alter` bằng tay. |
| **`import` block** | Đưa tài nguyên đã tạo tay vào state **không** cần destroy + create — bắt buộc với pipe/task đang chạy. |
| **`lifecycle { ignore_changes }`** | Chấp nhận không quản lý một field (ví dụ `when` của task) để tránh force-recreate. Phải ghi lý do. |
| **IAM role + trust policy** | Role AWS mà Snowflake assume để đọc S3; trust policy giới hạn **ai** được assume và với `sts:ExternalId` nào. |
| **`external_id`** | Điều kiện chống confused-deputy trong trust policy; chỉ có sau khi `storage integration` tồn tại → phải apply **2 phase**. |
| **OIDC (GitHub Actions)** | Cách lấy credential AWS tạm thời qua `permissions: id-token: write` — không lưu static access key trong secrets. |
| **AWS DMS** | Database Migration Service: replicate Postgres → S3/Snowflake; `full-load-and-cdc` = snapshot + thay đổi liên tục. |
| **AWS Glue job** | Spark managed. **DPU** = đơn vị compute ($0,44/DPU-giờ), **worker type** G.1X/G.2X, **bookmark** = con trỏ "đã xử lý file nào". |
| **Glue bookmark** | **State**, không phải config: gắn với tên job, quyết định job đọc lại file cũ hay chỉ file mới. `job-bookmark-enable/disable/pause`. |
| **Amazon MWAA** | Managed Airflow (2.7 ở dự án này); ~$0,49/giờ cho `mw1.small` + tiền worker scale theo tải. |
| **DAG / Operator / Sensor / TaskGroup** | DAG = đồ thị công việc; Operator = 1 task cụ thể; Sensor = task chờ điều kiện; TaskGroup = nhóm task cho gọn UI. |
| **`mode="reschedule"`** | Sensor nhả worker slot khi chờ (thay vì giữ) — chờ 40 phút mà giữ slot là đốt tiền worker. |
| **`max_active_runs=1`** | Cấm 2 run chồng nhau — tương đương `allow_overlapping_execution = false` của Snowflake Task. |
| **Step Functions / ASL** | State machine của AWS, định nghĩa bằng JSON (Amazon States Language); rẻ (~$0,025/1.000 transition) nhưng khó đọc, khó review. |
| **GitHub Actions artifact + `environment`** | Artifact = file `tfplan` được upload/xuống giữa job; `environment: production` = cổng approval thủ công trước khi apply. |

---

## [1] CƠ CHẾ THẬT

### 5.1 Layout repo + state backend S3 + DynamoDB lock

```text
infra/
  modules/
    snowflake-warehouse/      # warehouse + resource monitor + grants
    snowflake-raw/            # database, schema, storage integration, stage, pipe, stream
    snowflake-curated/        # task DAG, dynamic table, grants cho dbt role
    aws-streaming/            # kinesis, firehose, lambda, s3, iam
    aws-batch/                # dms, glue catalog + job, s3
  envs/
    dev/   main.tf  backend.hcl
    prod/  main.tf  backend.hcl
```

```hcl
# envs/prod/backend.hcl  (truyền bằng: terraform init -backend-config=backend.hcl)
bucket         = "mochi-tfstate"
key            = "prod/terraform.tfstate"
region         = "ap-southeast-1"
dynamodb_table = "mochi-tf-lock"
encrypt        = true
```

```hcl
# bootstrap (chạy 1 lần bằng tay, ACCOUNTADMIN + root AWS)
resource "aws_dynamodb_table" "tf_lock" {
  name         = "mochi-tf-lock"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "LockID"
  attribute {
    name = "LockID"
    type = "S"
  }
}

resource "aws_s3_bucket" "tfstate" { bucket = "mochi-tfstate" }
resource "aws_s3_bucket_versioning" "tfstate" {
  bucket = aws_s3_bucket.tfstate.id
  versioning_configuration { status = "Enabled" }
}
```

**Vì sao phải có lock, bằng con số:** tháng 10, tôi và Ken apply cùng lúc (2 terminal, 2 PR). Không có lock → cả hai cùng đọc state cũ, cùng `create or replace task`, cái sau ghi đè state của cái trước → state lệch khỏi thực tế 3 resource, và tôi phát hiện 2 ngày sau khi `terraform plan` báo "will destroy 1 task" cho một task đang chạy production. DynamoDB lock biến việc đó thành một câu `Error: Error acquiring the state lock` — khó chịu nhưng an toàn.

### 5.2 Snowflake provider — những resource tôi thực sự dùng

```hcl
terraform {
  required_providers {
    snowflake = { source = "snowflakedb/snowflake", version = "~> 0.95" }
    aws       = { source = "hashicorp/aws", version = "~> 5.40" }
  }
}

provider "snowflake" {
  organization_name = "MOCHI"
  account_name      = "mochi_prod"
  user              = "TERRAFORM_SVC"
  role              = "SYSADMIN"
  authenticator     = "SNOWFLAKE_JWT"          # key-pair, không password
  private_key_path  = "/etc/snowflake/rsa_key.p8"
  warehouse         = "ADMIN_XS"
}
```

| Resource | Dùng cho | Ghi chú thực chiến |
|---|---|---|
| `snowflake_warehouse` | 3 → 4 warehouse | `initially_suspended = true` bắt buộc, nếu không nó tạo ra và chạy luôn |
| `snowflake_database` / `_schema` | RAW / CURATED / ANALYTICS / OPS | `is_transient` cho dev |
| `snowflake_account_role` | `DE_PROD`, `ANALYST`, `DBT_PROD`, `TERRAFORM_SVC` | |
| `snowflake_grant_privileges_to_account_role` | grant warehouse/db/schema/table | đây là resource "đúng" ở provider ≥ 0.87 |
| `snowflake_storage_integration` | `MOCHI_S3_INT` | `desc` ra `external_id` rồi đẩy vào IAM trust |
| `snowflake_stage` / `snowflake_pipe` | `RAW.MOCHI_STAGE`, `RAW.EVENTS_PIPE` | **đổi `definition` = force recreate pipe** |
| `snowflake_stream_on_table` | 14 stream CDC | `show_initial_rows = false` |
| `snowflake_task` | 1 root + 12 child task | đổi `when`/`sql_statement` **có thể** force recreate |
| `snowflake_dynamic_table` | 6 DT tầng mart | |
| `snowflake_resource_monitor` | `MOCHI_MONTHLY_CAP` | |

```hcl
resource "snowflake_grant_privileges_to_account_role" "dbt_usage_wh" {
  account_role_name = snowflake_account_role.dbt_prod.name
  privileges        = ["USAGE", "OPERATE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.transform_m.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "analyst_adhoc" {
  account_role_name = snowflake_account_role.analyst.name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.adhoc_s.name     # analyst KHÔNG có quyền trên TRANSFORM_*
  }
}
```

**3 giới hạn của provider mà tôi phải thiết kế vòng qua** (nói ra khi phỏng vấn rất ăn điểm vì nó chứng minh bạn đã dùng thật):

1. **Provider không reconcile trạng thái `RESUMED`/`SUSPENDED` của task và pipe.** `enabled = true` chỉ tác động lúc tạo. Nếu ai đó `alter task ... suspend`, `plan` vẫn sạch. Đây chính là gốc sự cố chủ đề 1.
2. **`when` clause / `definition` change thường = destroy + create**, kéo theo mất state (task mới SUSPENDED, pipe mới bỏ qua file đang chờ).
3. **Grant drift im lặng**: ai đó `grant select` tay bằng Snowsight → plan không thấy, vì provider chỉ quản lý những grant nó tạo.

### 5.3 AWS side — trust policy với `external_id` là chỗ hay sai nhất

```hcl
data "aws_iam_policy_document" "snowflake_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [var.snowflake_iam_user_arn]   # STORAGE_AWS_IAM_USER_ARN từ `desc integration`
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.snowflake_external_id]       # STORAGE_AWS_EXTERNAL_ID từ `desc integration`
    }
  }
}

resource "aws_iam_role" "snowflake_s3" {
  name               = "snowflake-mochi-s3"
  assume_role_policy = data.aws_iam_policy_document.snowflake_trust.json
}
```

Đây là vòng lặp con gà–quả trứng kinh điển: `external_id` chỉ có sau khi `storage integration` tồn tại trong Snowflake, mà integration lại cần `storage_aws_role_arn` của role AWS. Tôi giải bằng **2 phase**: phase 1 tạo role với `external_id = "PENDING"` → apply → `desc integration` lấy giá trị thật → ghi vào `prod.tfvars` → phase 2 apply lại trust policy. Nếu bạn tạo role sau integration, integration sẽ báo `STORAGE_AWS_EXTERNAL_ID` không khớp và pipe fail **im lặng** (S3 notification vẫn gửi, Snowflake từ chối với `Access Denied` trong `COPY_HISTORY`).

```hcl
module "aws_batch" {
  source = "../../modules/aws-batch"

  dms_replication_instance_class = "dms.r6i.xlarge"
  dms_tasks = {
    orders      = { schema = "sales", table = "orders",      load_type = "full-load-and-cdc" }
    order_lines = { schema = "sales", table = "order_lines", load_type = "full-load-and-cdc" }
    customers   = { schema = "crm",   table = "customers",   load_type = "full-load-and-cdc" }
  }

  glue_jobs = {
    raw_load = {
      glue_version      = "4.0"
      worker_type       = "G.2X"
      number_of_workers = 10
      script_location   = "s3://mochi-scripts/raw_load.py"
      default_arguments = {
        "--job-bookmark-option"              = "job-bookmark-enable"   # ← STATE, KHÔNG đổi
        "--enable-metrics"                   = "true"
        "--enable-continuous-cloudwatch-log" = "true"
        "--RAW_BUCKET"                       = "s3://mochi-raw/batch/"
        "--SNOWFLAKE_STAGE"                  = "RAW.MOCHI_STAGE"
      }
    }
  }
}
```

`--job-bookmark-option` là **state, không phải config** — tôi in hoa nó trong module và thêm `validation` để CI fail nếu PR đổi giá trị (xem sự cố [4]).

---

### 5.4 So sánh 4 orchestrator — bảng tôi dùng để bảo vệ quyết định

| Tiêu chí | Snowflake Tasks | MWAA Airflow 2.7 | dbt Cloud scheduler | Step Functions |
|---|---|---|---|---|
| **Chi phí/tháng** | ~$650 (serverless task + 2 root task) | **~$410** (mw1.small $0,49/h + 2–6 worker) | quote 10/2023: ~$550 cho 5 seat Team + job-run *(tôi không nhớ chính xác bảng giá, đây là quote lúc đó)* | ~$3 (180.000 state transition × $0,025/1.000) |
| **Dependency cross-system** (DMS → Glue → dbt) | ❌ không gọi được AWS | ✅ native | ❌ chỉ trong dbt | ✅ nhưng viết bằng ASL JSON |
| **Backfill** | ❌ tự viết | ✅ `--start-date` / `catchup` | ✅ theo ngày | ⚠️ tự viết loop |
| **Retry/alerting** | `suspend_task_after_num_failures` | ✅ retry, SLA, callback | ✅ email/Slack | ✅ per-state |
| **Observability** | `task_history` | ✅ UI + log + lineage | ✅ UI đẹp | ⚠️ CloudWatch |
| **Chạy local được** | ❌ | ✅ `airflow standalone` | ❌ | ❌ |
| **Latency khởi động** | giây | **~2 phút** (heartbeat + worker boot) | ~30 s | ~100 ms |
| **Quyết định của team** | dùng cho **CDC trong warehouse** | dùng cho **batch DAG xuyên hệ thống** | loại: không orchestrate được Glue | loại: 3 DE phải maintain ASL |

**Kết luận tôi bảo vệ được:** không có orchestrator nào đúng cho mọi thứ, nên tôi **không** cố dùng 1 cái.

- Việc gì nằm hoàn toàn trong Snowflake (stream → MERGE, DAG nhiều bảng) → **Snowflake Tasks**: latency giây, ~$650/tháng cho 288 lần chạy/ngày; đổi lại mất retry UI và không backfill được.
- Việc gì vắt qua AWS (DMS → Glue → dbt → Snowflake) → **MWAA**: đắt hơn Step Functions $407/tháng, nhưng 3 DE đọc được code, chạy local được, backfill bằng 1 tham số.

Rủi ro của 2 scheduler: **hai nguồn sự thật về thời gian**. Kỷ luật tôi chốt: MWAA own **giờ chạy** của batch; Snowflake Task **không** được đặt schedule trùng giờ đó, chỉ chạy theo `WHEN SYSTEM$STREAM_HAS_DATA` (event-driven). Nếu cả hai cùng time-driven, mỗi đêm sẽ có 2 thứ đánh nhau và không ai biết cái nào chạy trước.

### 5.5 DAG Airflow mẫu: DMS → Glue → dbt → Snowflake

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import boto3

def dms_task_is_done(task_arn: str) -> bool:
    dms = boto3.client("dms")
    r = dms.describe_replication_tasks(
        Filters=[{"Name": "replication-task-arn", "Values": [task_arn]}]
    )["ReplicationTasks"][0]
    if r["Status"] in ("running", "starting"):
        return False
    if r["Status"] != "stopped":
        raise ValueError(f"DMS task {task_arn} ended in status {r['Status']}")
    return True

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=3),
    "depends_on_past": False,
}

with DAG(
    dag_id="mochi_batch_daily",
    schedule="0 1 * * *",              # 01:00 ICT
    start_date=datetime(2023, 9, 1),
    catchup=False,
    max_active_runs=1,                 # không cho 2 run chồng nhau
    default_args=default_args,
    tags=["mochi", "batch"],
) as dag:

    dms_start = BashOperator(
        task_id="dms_start_orders",
        bash_command=(
            "aws dms start-replication-task "
            "--replication-task-arn {{ var.value.dms_orders_arn }} "
            "--start-replication-task-type reload-target"
        ),
    )

    dms_wait = PythonSensor(
        task_id="dms_wait_orders",
        python_callable=dms_task_is_done,
        op_kwargs={"task_arn": "{{ var.value.dms_orders_arn }}"},
        poke_interval=60,
        timeout=60 * 60 * 2,
        mode="reschedule",             # nhả worker slot khi chờ → đỡ tiền worker
    )

    with TaskGroup("glue") as glue:
        raw_load = GlueJobOperator(
            task_id="raw_load_to_s3",
            job_name="mochi-raw-load",
            script_args={"--execution_date": "{{ ds }}"},
            wait_for_completion=True,
            verbose=True,
        )
        catalog_refresh = GlueJobOperator(
            task_id="catalog_refresh",
            job_name="mochi-catalog-refresh",
            wait_for_completion=True,
        )
        raw_load >> catalog_refresh

    with TaskGroup("dbt") as dbt_group:
        dbt_deps = BashOperator(
            task_id="dbt_deps", bash_command="cd /usr/local/airflow/dbt && dbt deps"
        )
        dbt_freshness = BashOperator(
            task_id="dbt_source_freshness",
            bash_command="cd /usr/local/airflow/dbt && dbt source freshness --target prod",
        )
        dbt_build = BashOperator(
            task_id="dbt_build",
            bash_command=(
                "cd /usr/local/airflow/dbt && "
                "dbt build --target prod --fail-fast --select tag:daily"
            ),
        )
        dbt_deps >> dbt_freshness >> dbt_build

    pipe_rescan = SQLExecuteQueryOperator(
        task_id="snowpipe_force_rescan",
        conn_id="snowflake_prod",
        sql="select system$pipe_force_rescan('RAW.PUBLIC.EVENTS_PIPE')",
    )

    publish = SQLExecuteQueryOperator(
        task_id="publish_marts",
        conn_id="snowflake_prod",
        sql="call analytics.sp_refresh_mart_revenue();",
    )

    dms_start >> dms_wait >> glue >> dbt_group >> pipe_rescan >> publish
```

Ba chi tiết trong DAG này đều là bài học thật:
- **`mode="reschedule"`** trên sensor DMS — chờ 40 phút mà giữ worker slot là đốt tiền worker vô ích (MWAA scale worker theo nhu cầu nên slot bị giữ = thêm worker = thêm tiền).
- **`max_active_runs=1`** — chống chồng run, đúng lý do với `allow_overlapping_execution = false` ở chủ đề 1.
- **`dbt source freshness` đứng trước `dbt build`** — nguồn chưa sẵn sàng thì fail sau 30 giây, đừng để dbt chạy 25 phút rồi mới chết.

### 5.6 Drift Task/Stream, và cách tôi phát hiện nó

Trình tự tôi dùng, rẻ → đắt:

```bash
# 1. Plan định kỳ, chỉ để phát hiện drift (không apply)
terraform plan -detailed-exitcode -refresh=true -out=tfplan > plan.txt 2>&1
echo $?     # 0 = sạch, 2 = có thay đổi (drift hoặc code mới), 1 = lỗi
```

```hcl
# 2. Với resource đã bị tạo tay, import thay vì destroy + create
import {
  to = snowflake_task.merge_orders
  id = "CURATED.PUBLIC.T_MERGE_ORDERS"
}
```

```hcl
# 3. Chấp nhận phần không quản lý được, nhưng PHẢI ghi lý do
lifecycle {
  ignore_changes = [when]   # provider force-recreate khi đổi `when` → không an toàn
}
```

Drift phổ biến nhất trong dự án và cách xử lý:

| Drift | Ai tạo ra | Terraform có thấy? | Cách xử lý |
|---|---|---|---|
| `alter task ... resume` sau sự cố | on-call | ❌ | thêm bước post-apply assert `show tasks` không có `suspended` |
| `alter task ... suspend` để tạm dừng pipeline | on-call | ❌ | monitor task state, alert nếu > 1 task suspended > 30 phút |
| `grant select` tay qua Snowsight | analyst muốn nhanh | ❌ | `terraform plan` sạch → dùng **audit query** trên `account_usage.grants_to_roles` đối chiếu |
| Đổi `sql_statement` của task bằng tay khi hotfix | on-call (chính tôi) | ❌ | cấm tuyệt đối; nếu gấp thì dùng `snowsql -f` trong PR, không `alter` tay |
| Pipe bị recreate → mất file trong queue | Terraform | ✅ nhưng đã muộn | `purge = false` + `system$pipe_force_rescan()` sau apply |

### 5.7 CI/CD GitHub Actions — OIDC, không lưu static key

```yaml
name: terraform
on:
  pull_request: { paths: ['infra/**'] }
  push:         { branches: ['main'], paths: ['infra/**'] }

permissions:
  id-token: write        # OIDC → assume role, không cần AWS_ACCESS_KEY_ID
  contents: read
  pull-requests: write

jobs:
  plan:
    runs-on: ubuntu-latest
    defaults: { run: { working-directory: infra/envs/prod } }
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
        with: { terraform_version: '1.7.5' }

      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/gha-terraform
          aws-region: ap-southeast-1

      - name: Snowflake private key
        run: |
          echo "${{ secrets.SNOWFLAKE_TF_PRIVATE_KEY }}" > /tmp/rsa_key.p8
          chmod 600 /tmp/rsa_key.p8

      - run: terraform init -backend-config=backend.hcl -input=false
      - run: terraform validate
      - run: terraform plan -detailed-exitcode -input=false -out=tfplan
        continue-on-error: true
        id: plan

      - uses: actions/upload-artifact@v4
        with: { name: tfplan, path: infra/envs/prod/tfplan }

      - name: Fail nếu plan lỗi
        if: steps.plan.outcome == 'failure'
        run: exit 1

  apply:
    if: github.ref == 'refs/heads/main'
    needs: plan
    runs-on: ubuntu-latest
    environment: production        # ← manual approval gate
    defaults: { run: { working-directory: infra/envs/prod } }
    steps:
      - uses: actions/checkout@v4
      - uses: hashicorp/setup-terraform@v3
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::123456789012:role/gha-terraform
          aws-region: ap-southeast-1
      - run: terraform init -backend-config=backend.hcl -input=false
      - uses: actions/download-artifact@v4
        with: { name: tfplan, path: . }
      - run: terraform apply -input=false -auto-approve tfplan
      - name: Post-apply assert — không task nào suspended
        run: |
          out=$(snowsql -c prod -q "show tasks in schema curated.public" -o output_format=tsv)
          if echo "$out" | grep -qi suspended; then
            echo "::error::Có task bị SUSPENDED sau apply"; exit 1
          fi
```

Điểm quan trọng nhất: **apply đúng cái `tfplan` đã được review**, không apply lại từ code — nếu không, thứ được apply khác thứ được review. Tôi mắc lỗi này đúng một lần, và nó làm task bị recreate mà không ai review phần thay đổi.

---

## [2] CÂU NÓI MẪU "NHƯ NGƯỜI ĐÃ LÀM"

"Tôi own Terraform cho toàn bộ hạ tầng dữ liệu — khoảng 180 resource, 2 môi trường, state trên S3 + DynamoDB lock. Nghe thì gọn, nhưng bài học đắt nhất của tôi là: **Terraform không quản lý được state bên trong Snowflake**.

Cụ thể: provider Snowflake có `enabled = true` trên task, nhưng nó chỉ tác động lúc tạo. Nếu ai đó `alter task ... suspend`, `terraform plan` vẫn báo sạch. Đó chính là sự cố 2 ngày không consume stream mà tôi kể ở chủ đề 1 — nguyên nhân là nâng version provider làm task bị `destroy + create`, và task mới sinh ra ở trạng thái SUSPENDED. Từ đó tôi thêm bước **post-apply assert**: chạy `show tasks`, nếu có cái nào `suspended` thì CI fail. Một dòng grep chặn được cả một lớp sự cố.

Về orchestration, tôi không cố dùng một công cụ cho mọi thứ. Snowflake Tasks lo phần CDC trong warehouse — latency giây, ~$650/tháng cho 288 lần chạy/ngày. MWAA lo phần batch xuyên hệ thống DMS → Glue → dbt → Snowflake — $410/tháng cho `mw1.small` + worker; đắt hơn Step Functions khoảng $407/tháng nhưng 3 DE đọc được code và backfill bằng một tham số. Tôi có cân nhắc dbt Cloud scheduler và loại, vì nó không gọi được Glue.

Cái tôi hối tiếc nhất: `--job-bookmark-option` nằm trong `default_arguments` của Glue job, và một PR hotfix đổi nó thành `job-bookmark-disable` để 'force reprocess một partition bị kẹt'. PR merge, không ai revert, và mỗi đêm job reprocess toàn bộ 3 ngày dữ liệu. Ba ngày sau chúng tôi mất $800 và phải full-refresh 2 mart. Từ đó tôi có nguyên tắc: **bookmark là state, không phải config** — nó nằm trong danh sách biến bị cấm sửa, và tôi validate nó bằng `validation` block trong module."

---

## [3] 3 CÂU HỎI ĐÀO SÂU NHẤT

**Q1: "Terraform drift với Snowflake — anh phát hiện thế nào khi provider không thấy thay đổi?"**

Ba lớp, vì `plan` một mình không đủ. (1) **Plan định kỳ** nightly với `-detailed-exitcode` (mã 2 = có thay đổi) — bắt được drift ở resource provider *có* quản lý. (2) **Assert sau apply và sau mỗi giờ** cho những thứ provider không reconcile: `show tasks` phải không có `suspended`; `show pipes` phải `running` và `pendingFileCount` không tăng đơn điệu. (3) **Audit query** cho grant: đối chiếu `account_usage.grants_to_roles` với danh sách grant trong code — vì `grant select` tay qua Snowsight là loại drift mà `plan` **vĩnh viễn** không thấy. Với resource bị tạo tay, tôi dùng `import` block chứ không destroy + create, vì destroy một pipe là mất file đang chờ trong queue.

**Q2: "Khi nào dùng Snowflake Tasks, khi nào dùng Airflow? Ranh giới ở đâu?"**

Ranh giới của tôi là **ranh giới hệ thống**, không phải ranh giới công nghệ. Nếu toàn bộ công việc nằm trong Snowflake (stream → MERGE, DAG nhiều bảng, dynamic table refresh) thì dùng Task: latency giây, không có tầng trung gian để fail, ~$650/tháng. Nếu phải vắt qua AWS (DMS → Glue → Snowflake) thì Task **không thể** làm được — nó không gọi được API AWS — nên buộc phải Airflow. Cái giá khi dùng cả hai là **hai nguồn sự thật về thời gian**, nên tôi đặt kỷ luật: Airflow own giờ chạy batch, Task chỉ chạy event-driven theo `WHEN SYSTEM$STREAM_HAS_DATA`. Tôi không dùng Task cho batch theo giờ và không dùng Airflow cho việc trong warehouse, vì mỗi lần vượt ranh giới là thêm 2 phút overhead và thêm một chỗ nữa để debug lúc 2 giờ sáng.

**Q3: "CI/CD cho Terraform: chống 2 người apply cùng lúc thế nào, và quản lý credential ra sao?"**

State lock bằng DynamoDB `LockID` — không có nó, tôi và Ken từng apply cùng lúc và state lệch khỏi thực tế 3 resource, phát hiện 2 ngày sau. Credential: **không** lưu static key. AWS dùng OIDC (`permissions: id-token: write` + `configure-aws-credentials` assume role) nên không có long-lived key nào trong secrets. Snowflake dùng **key-pair auth** (`authenticator = SNOWFLAKE_JWT`, private key là secret, public key set vào user `TERRAFORM_SVC`), rotate 90 ngày. Nguyên tắc quan trọng nhất: CI **plan → upload `tfplan` artifact → review → apply đúng artifact đó**, không apply lại từ code; và apply job nằm trong `environment: production` để có manual approval.

---

## [4] SỰ CỐ THẬT — Glue bookmark bị tắt trong Terraform, reprocess 3 ngày, $800

**Phát hiện qua đâu:** Thứ Hai 11/12/2023, dbt test `volume_anomaly` trên `raw.events` fire: hôm nay 4,1× median 7 ngày. Đây là lần thứ hai cái test tự viết ở chủ đề 2 cứu tôi.

**Debug:**

```sql
-- 1. Row count theo ngày: thấy reprocess từ 09/12
select date_trunc('day', _ingest_ts)::date d, count(*) n
from raw.events
where _ingest_ts >= '2023-12-05'
group by 1 order by 1;
-- 08/12: 41,2 M   (bình thường)
-- 09/12: 118,7 M  (2,9×)
-- 10/12: 121,4 M  (2,9×)
-- 11/12: 119,9 M  (2,9×)
```

```bash
# 2. Glue job run — mỗi đêm đọc lại toàn bộ prefix thay vì chỉ file mới
aws glue get-job-runs --job-name mochi-raw-load --max-items 5 \
  --query 'JobRuns[].{Id:Id,State:JobRunState,Exec:ExecutionTime,DPUSeconds:DPUSeconds}'
# DPUSeconds tăng từ 36.000 (10h) lên 104.000 (29h) mỗi run
```

```bash
# 3. So sánh default_arguments hiện tại với git history → thủ phạm
aws glue get-job --job-name mochi-raw-load \
  --query 'Job.DefaultArguments."--job-bookmark-option"'
# "job-bookmark-disable"        ← SAI

git log -p --follow infra/modules/aws-batch/main.tf | grep -n "job-bookmark"
# commit 8f3c21a (08/12, "hotfix: force reprocess stuck partition")
#   -  "--job-bookmark-option" = "job-bookmark-enable"
#   +  "--job-bookmark-option" = "job-bookmark-disable"
```

**Root cause:** PR hotfix 08/12 của on-call (chính tôi) đổi `--job-bookmark-option` để force reprocess **một** partition bị kẹt. Không có test, không có validation, merge trực tiếp vào `main`, và **không ai revert**. Glue bookmark bị disable → mỗi run đọc lại **toàn bộ** prefix `s3://mochi-raw/batch/` = 3 ngày dữ liệu mỗi đêm, không phân biệt file đã xử lý.

**Thiệt hại ($800) — tôi bóc tách vì sếp hỏi từng đồng:**

| Thành phần | Chi tiết | USD |
|---|---|---|
| Glue | 10 worker G.2X = 20 DPU, chạy thêm 9 h/đêm × 3 đêm = 540 DPU-giờ × $0,44 | $238 |
| Snowflake `TRANSFORM_M` | 3 ngày dữ liệu × 3 lần reprocess = 96 credit × $3 | $288 |
| dbt `--full-refresh` 2 mart để dedupe | 68 credit × $3 | $204 |
| S3 GET request + data scanned | 6 TB × 3 lần | $70 |
| **Tổng** | | **$800** |

**Fix:**
1. Revert về `job-bookmark-enable`, apply qua CI (không apply tay) — 4 phút.
2. Dedupe: `dbt build --select mart_revenue_daily mart_ops_daily --full-refresh` mất 41 phút, và `raw.events` dedupe bằng MERGE trên `event_id` (may là raw đã có PK).
3. Thêm `validation` block để CI fail nếu ai đổi biến này:

```hcl
variable "job_bookmark_option" {
  type    = string
  default = "job-bookmark-enable"

  validation {
    condition     = var.job_bookmark_option == "job-bookmark-enable"
    error_message = "job-bookmark-option là STATE, không phải config. Muốn backfill thì dùng tham số run-time (--job-bookmark-option job-bookmark-disable) trên run cụ thể, KHÔNG đổi default_arguments."
  }
}
```

4. Quy trình: muốn reprocess một partition thì dùng **`--execution_date` + filter trong script**, hoặc start job run với override argument — **không** đổi default argument trong Terraform. Đây là điểm khác biệt cốt lõi: default argument là **cấu hình cho tất cả các lần chạy tương lai**; override là **cho đúng một lần**.

**Bài học:** *Bookmark là state, không phải config.* Và: một PR "hotfix" 1 dòng có thể đắt hơn một refactor 500 dòng, nếu nó chạm vào state. Từ đó module Glue của tôi có 3 biến bị khoá bằng `validation`: `--job-bookmark-option`, `--enable-metrics`, và `--SNOWFLAKE_STAGE`.

---

## [5] 5 KEYWORD + định nghĩa "theo cách tôi hiểu khi làm dự án"

1. **State lock (DynamoDB `LockID`)** — hàng rào chống 2 người apply cùng lúc; thiếu nó thì state lệch khỏi thực tế mà `plan` vẫn "sạch" — loại lỗi tệ nhất vì không có tín hiệu nào.
2. **Drift** — khác biệt giữa state và thực tế; với Snowflake, 3 thứ drift mà `plan` **không bao giờ** thấy: task resume/suspend, grant tay, và `sql_statement` bị `alter` bằng tay.
3. **Glue bookmark** — con trỏ "đã xử lý file nào" của Glue job, gắn với tên job; nó là **state**, nên đổi default argument = đổi hành vi của mọi lần chạy tương lai.
4. **`external_id`** — điều kiện `sts:ExternalId` trong trust policy, chống confused-deputy; nó chỉ có sau khi `storage integration` tồn tại → phải apply 2 phase.
5. **Ranh giới orchestrator** — Tasks cho việc *trong* warehouse (event-driven), Airflow cho việc *xuyên* hệ thống (time-driven); dùng lẫn là có 2 nguồn sự thật về thời gian.

---

## [6] WORK JOURNAL ENTRY

> **2023-12-13, Thứ Tư — ngày thứ 101**
>
> $800. Vì một dòng trong `default_arguments` mà chính tôi viết, trong một PR mà chính tôi gọi là "hotfix 1 phút".
>
> Thứ Sáu tuần trước, có một partition bị kẹt trong Glue. Tôi không muốn chờ, tôi đổi bookmark thành disable, apply, thấy job chạy lại đúng cái tôi cần. Tôi đóng laptop đi về. Tôi **không** revert. Thứ Bảy, Chủ nhật, thứ Hai — job reprocess toàn bộ 3 ngày mỗi đêm, và cái test `volume_anomaly` tôi viết ở chủ đề 2 mới là thứ duy nhất hét lên.
>
> Điều làm tôi khó chịu nhất không phải tiền. Là việc tôi đã tự hào về quy trình: CI cho Terraform, plan có review, apply artifact. Nhưng `apply` nhanh bằng tay vẫn luôn tồn tại như một đường tắt, và tôi dùng nó đúng lúc mệt nhất.
>
> Sáng nay tôi thêm `validation` block, khoá 3 biến. Anand đọc PR, comment đúng một câu: "tốt, nhưng cái làm em an toàn không phải validation, mà là em không còn apply tay nữa". Anh ấy đúng.
>
> Việc mai: xoá quyền `snowsql` prod khỏi máy tôi.

---

## [7] CÂU HỎI NGƯỢC

> "Ai own Terraform state cho Snowflake ở bên anh/chị — DE, platform, hay một team riêng? Và có ai **review plan** trước khi apply, hay apply là một bước tự động sau merge? Em hỏi vì ở dự án trước em từng là người vừa viết PR vừa apply tay lúc 11 giờ đêm, và cái đường tắt đó đã khiến chúng tôi mất $800."

---

---

