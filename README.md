# Fleet Analyzer

Temporal serverless worker (AWS Lambda) that analyzes namespace workflow history export files to compute **billable actions**, **active storage**, and **retained storage** costs by workflow, day, and month.

## Architecture

```
CoordinatorWorkflow (pages S3, fans out)
  └─ AnalyzePageWorkflow (one per S3 page of ~1000 files)
       └─ AnalyzeFileWorkflow (one per export file)
            └─ AnalyzeExportFile activity
                 ├─ Downloads file from S3
                 ├─ Unmarshals export/v1.WorkflowExecutions proto
                 ├─ For each closed execution: computes actions + active/retained storage
                 └─ Bulk-upserts per-billing-day rows into PostgreSQL (wf_analysis_by_day table)
```

Export files are filtered to a date range (defaulting to today) so incremental daily runs only process new files. All workflows expose a `"progress"` query that returns live metrics while the run is in-flight.

## Prerequisites

- AWS CLI configured with appropriate credentials
- Go 1.26+
- A Temporal Cloud namespace with a serverless worker deployment configured
- `temporal.toml` (copy from `temporal.toml.example` and fill in your namespace/address)
- The Temporal API key stored in AWS Secrets Manager

## Setup

1. Copy and fill in the Temporal CLI config:
   ```bash
   cp temporal.toml.example temporal.toml
   # Edit temporal.toml: set address, namespace, and api_key for your Temporal Cloud namespace
   ```

   > `temporal.toml` is gitignored — never commit it.

2. Set environment variables:
   Store your Temporal Cloud API key as a secret in AWS Secrets Manager, then:
   ```bash
   export AWS_PROFILE="<your-aws-profile>"
   export TEMPORAL_EXTERNAL_ID="<your-external-id>"  # must match Temporal Cloud Worker Integration config
   export S3_BUCKET="<your-s3-bucket>"               # bucket containing the Temporal namespace export files
   export TEMPORAL_API_KEY_SECRET_ARN="<arn:aws:secretsmanager:...>"
   ```

3. Install dependencies:
   ```bash
   go mod tidy
   ```

4. Deploy (builds, uploads, deploys CloudFormation, initialises the database schema):
   ```bash
   chmod +x deploy-lambda.sh
   ./deploy-lambda.sh
   ```

   The script:
   - Builds a Linux ARM64 binary and zips it with `temporal.toml`
   - Uploads the zip to S3
   - Deploys/updates the CloudFormation stack (Aurora Serverless v2, RDS Proxy, Lambda, IAM, security groups)
   - Runs `schema.sql` against the Aurora cluster via the RDS Data API (idempotent — safe to re-run on updates)
   - Updates the Lambda function code

## Starting a Run

Use the Temporal CLI to start the coordinator.

**Today's exports only (recommended for daily runs):**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type CoordinatorWorkflow \
  --workflow-id run-2026-07-28 \
  --input '{"runID":"run-2026-07-28","storageRateGBHour":0.0195}' \
  --profile "<your-profile>"
```

**Specific date range:**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type CoordinatorWorkflow \
  --workflow-id run-july-2026 \
  --input '{"runID":"run-july-2026","startDate":"2026-07-01","endDate":"2026-07-28","storageRateGBHour":0.0195}' \
  --profile "<your-profile>"
```

**Reprocess everything (all files under the S3 prefix):**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type CoordinatorWorkflow \
  --workflow-id run-all-2026-07-28 \
  --input '{"runID":"run-all-2026-07-28","reprocessAll":true,"storageRateGBHour":0.0195}' \
  --profile "<your-profile>"
```

**Higher concurrency (faster for large backlogs, more Postgres write pressure):**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type CoordinatorWorkflow \
  --workflow-id run-2026-07-28-fast \
  --input '{"runID":"run-2026-07-28-fast","storageRateGBHour":0.0195,"maxConcurrentPages":20}' \
  --profile "<your-profile>"
```

### Daily schedule

Temporal Cloud [exports](https://docs.temporal.io/cloud/export) run hourly and guarantee delivery within 24 hours of workflow close, so
the schedule fires at 03:00 UTC (after the first export of the day/and yesterday's should be done) and processes a window
of 2 days ago → yesterday, ensuring the full 24-hour delivery window has elapsed for 2 days ago.
So it *should* get everything from yesterday if export is on time, and it *definitely* gets everything from 2 days ago, so no gaps are possible.

```bash
temporal schedule create \
  --schedule-id fleet-analyzer-daily \
  --cron "0 3 * * *" \
  --type CoordinatorWorkflow \
  --task-queue fleet-analyzer \
  --workflow-id fleet-analyzer-daily \
  --overlap-policy Skip \
  --time-zone "UTC" \
  --input '{"storageRateGBHour":0.0195,"maxConcurrentPages":20}' \
  --profile "<your-profile>"
```

With empty input (`{}`), `runID` defaults to the workflow execution ID, `startDate` to 2 days ago,
and `endDate` to yesterday — see [coordinator.go](workflows/coordinator.go#L52).

To trigger an immediate out-of-cycle run:
```bash
temporal schedule trigger --schedule-id fleet-analyzer-daily --profile "<your-profile>"
```

### Input fields

| Field | Required | Description |
|-------|----------|-------------|
| `runID` | no | Unique run identifier; defaults to the workflow execution ID |
| `storageRateGBHour` | no | Storage rate in $/GB-hour (default: `0.0195`) |
| `startDate` | no | First export upload date to process, `YYYY-MM-DD` (default: 2 days ago) |
| `endDate` | no | Last export upload date to process, `YYYY-MM-DD` (default: yesterday) |
| `reprocessAll` | no | If `true`, ignore date filtering and process every file under the S3 prefix |
| `maxConcurrentPages` | no | Max number of `AnalyzePageWorkflow` children running at once (default: `5`) |

> **Note:** `startDate`/`endDate` filter on the date embedded in the S3 export key path
> (`temporal-workflow-history/export/<namespace>/YYYY/MM/DD/...`), which is the upload date,
> not the workflow close date.

## Querying progress

All three workflow types register a `"progress"` query handler that returns live metrics.

```bash
# Top-level run progress (pages, files, workflows, cost estimate)
temporal workflow query \
  --workflow-id <coordinator-workflow-id> \
  --query-type progress \
  --profile "<your-profile>"

# Page-level progress
temporal workflow query \
  --workflow-id page-<runID>-0000 \
  --query-type progress \
  --profile "<your-profile>"

# File-level progress
temporal workflow query \
  --workflow-id analyze-<runID>-<hash> \
  --query-type progress \
  --profile "<your-profile>"
```

The coordinator's `progress` result includes `estimatedCostUSD`, which is computed from the accumulated page totals after all pages complete.

## Reading Results via Workflows

`ReadDayTableWorkflow` and `ReadMonthTableWorkflow` query the `wf_by_day` and `wf_by_month`
views respectively and return the matching rows together with aggregate totals — no direct
database access needed.

**Day-level results for a date range:**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type ReadDayTableWorkflow \
  --input '{"startDate":"2026-07-01","endDate":"2026-07-22"}' \
  --profile "<your-profile>" \
  --workflow-id "doing-a-month-all-time-query"
```

**Month-level results filtered by namespace:**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type ReadMonthTableWorkflow \
  --input '{"startMonth":"2026-01","endMonth":"2026-07","namespace":"my-namespace"}' \
  --profile "<your-profile>"
```

**Month totals (all time):**
```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type ReadMonthTableWorkflow \
  --input '{}' \
  --profile "<your-profile>" \
  --workflow-id "doing-a-month-all-time-query"
```

> **Note:** Results are keyed by workflow execution identity, not analysis run. Reprocessing
> the same export updates the existing workflow rows instead of creating a separate run slice.

### Input fields

**`ReadDayTableWorkflow`**

| Field | Required | Description |
|-------|----------|-------------|
| `startDate` | no | Earliest `wf_end_date` to include, `YYYY-MM-DD` |
| `endDate` | no | Latest `wf_end_date` to include, `YYYY-MM-DD` |
| `namespace` | no | Filter to a specific Temporal namespace |
| `workflowType` | no | Filter to a specific workflow type name |
| `customerType` | no | Filter to a specific `CustomerType` customer type |

**`ReadMonthTableWorkflow`**

Same as above but `startDate`/`endDate` are replaced by `startMonth`/`endMonth` (`YYYY-MM`).

### Result shape

Both workflows return a JSON object with three fields: `rows` (structured), `totals`
(aggregate sums), and `csv` (the same rows pre-formatted as comma-separated values).

**Getting the CSV with `temporal workflow execute`:**
```bash
temporal workflow execute \
  --task-queue fleet-analyzer \
  --type ReadDayTableWorkflow \
  --input '{"startDate":"2026-07-01","endDate":"2026-07-22"}' \
  --profile "<your-profile>" \
| jq -r '.csv'
```

`jq -r` (raw output) strips the JSON string encoding so the result is paste-ready CSV.

**Getting the CSV via query handler (while the workflow is open):**

Both workflows register a `"csv"` query handler at startup, so you can query the CSV at
any point during execution — useful when the activity is scanning a large table and you
want to inspect partial data, or just to retrieve the result without `jq`:

```bash
temporal workflow start \
  --task-queue fleet-analyzer \
  --type ReadDayTableWorkflow \
  --workflow-id read-day-2026-07 \
  --input '{"startDate":"2026-07-01","endDate":"2026-07-22"}' \
  --profile "<your-profile>"

# Query while the workflow is running (or immediately after the activity completes):
temporal workflow query \
  --workflow-id read-day-2026-07 \
  --query-type csv \
  --profile "<your-profile>"
```

> **Note:** Query handlers are only available while the workflow is open. For very fast
> queries (small tables), use the `temporal workflow execute` + `jq -r '.csv'` path instead.

**Example CSV output:**
```
billing_day,namespace,workflow_type,customertype,total_workflows,total_billable_actions,total_active_byte_secs,total_retained_byte_secs
2026-07-22,my-namespace,MyWorkflow,enterprise,1234,56789,1230000000.00,4560000000.00
```
```

## Data

Results are stored in an Aurora PostgreSQL cluster. The `fleet-analyzer-results` DynamoDB table is retained from an earlier version but is no longer written to.

### `wf_analysis_by_day` table

One row per (workflow execution, billing day). A workflow active across N calendar days contributes N rows, each holding metrics for that UTC day's slice of the workflow's lifetime.

| Column | Type | Description |
|--------|------|-------------|
| `wf_id` / `wf_run_id` | text | Unique workflow execution identity |
| `billing_day` | date | UTC calendar day these metrics are attributed to |
| `namespace` | text | Temporal Cloud namespace |
| `customertype` | text | `CustomerType` search attribute (or `"unknown"`) |
| `workflow_type` | text | Workflow type name |
| `wf_start_date` / `wf_end_date` | date | Workflow open/close dates (repeated across all billing-day rows for the same execution) |
| `billable_actions` | bigint | Billable actions whose event time falls within `billing_day` |
| `active_byte_secs` | float8 | Open-storage byte-seconds for the billing-day window |
| `retained_byte_secs` | float8 | Closed-storage byte-seconds — always `0` (see note below) |

> **Note:** `retained_byte_secs` is always `0` as a side effect of how this analysis is done.
> `GetBillableStorage` computes
> closed-storage byte-seconds as the time remaining between the terminal event
> and the supplied `endTime`. Because `AnalyzeWorkflow` passes
> `endTime = terminal-event time`, that duration is always zero. The column is
> kept for clarity and schema compatibility.

### Legacy `wf_analysis` table

Retained for reference; no longer written to. Contains one row per completed workflow execution with metrics bucketed at the workflow's end date.

### `wf_by_day` and `wf_by_month` views

Aggregate views computed from `wf_analysis_by_day`, grouping by `billing_day` (or its `YYYY-MM` truncation). `total_workflows` counts distinct workflow executions active on each period — a 30-day workflow contributes 1 to each of its 30 billing days.

```sql
-- Totals by billing day
SELECT * FROM wf_by_day WHERE period BETWEEN DATE '2026-07-01' AND DATE '2026-07-22';

-- Totals by billing month
SELECT * FROM wf_by_month WHERE period BETWEEN '2026-01' AND '2026-07';

-- Cost for all stored data (using your storage rate)
SELECT
  SUM(billable_actions)                          AS total_actions,
  SUM(active_byte_secs + retained_byte_secs)
    / 1073741824.0 / 3600.0 * 0.0195            AS estimated_cost_usd
FROM wf_analysis_by_day;
```

### Connecting to the database

The proxy endpoint is available in the CloudFormation stack outputs:

```bash
PG_HOST=$(aws cloudformation describe-stacks \
  --stack-name fleet-analyzer \
  --query "Stacks[0].Outputs[?OutputKey=='DBProxyEndpoint'].OutputValue" \
  --output text)

# Fetch credentials (ARN is in the stack outputs)
SECRET_ARN=$(aws cloudformation describe-stacks \
  --stack-name fleet-analyzer \
  --query "Stacks[0].Outputs[?OutputKey=='DBCredentialsSecretArn'].OutputValue" \
  --output text)
SECRET=$(aws secretsmanager get-secret-value \
  --secret-id "$SECRET_ARN" \
  --query SecretString --output text)
PG_USER=$(echo $SECRET | python3 -c "import sys,json; print(json.load(sys.stdin)['username'])")
PG_PASS=$(echo $SECRET | python3 -c "import sys,json; print(json.load(sys.stdin)['password'])")

psql "host=$PG_HOST port=5432 user=$PG_USER password=$PG_PASS dbname=fleetanalyzer sslmode=require"
```

> **Note:** Lambda and the proxy are inside the VPC. Direct `psql` access from a developer machine requires a bastion, SSM port-forwarding, or connecting from an EC2 instance in the same VPC.

