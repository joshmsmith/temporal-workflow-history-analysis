#!/usr/bin/env bash
set -euo pipefail

STACK_NAME="${STACK_NAME:-fleet-analyzer}"
REGION="${AWS_REGION:-us-east-1}"
: "${S3_BUCKET:?S3_BUCKET env var is required (the S3 bucket containing Temporal export files)}"

# Temporal Cloud integration
: "${TEMPORAL_EXTERNAL_ID:?TEMPORAL_EXTERNAL_ID env var is required}"
: "${TEMPORAL_API_KEY_SECRET_ARN:?TEMPORAL_API_KEY_SECRET_ARN env var is required}"

# ── Build ──────────────────────────────────────────────────────────────────────

echo "==> Building for Linux ARM64..."
GOOS=linux GOARCH=arm64 go build -tags lambda.norpc -o bootstrap .

echo "==> Packaging..."
zip fleet-analyzer.zip bootstrap temporal.toml

echo "==> Uploading to s3://${S3_BUCKET}/lambda/fleet-analyzer.zip..."
aws s3 cp fleet-analyzer.zip "s3://${S3_BUCKET}/lambda/fleet-analyzer.zip"

# ── Infrastructure ─────────────────────────────────────────────────────────────

echo "==> Deploying CloudFormation stack ${STACK_NAME}..."
aws cloudformation deploy \
  --template-file cloudformation.yaml \
  --stack-name "${STACK_NAME}" \
  --region "${REGION}" \
  --capabilities CAPABILITY_NAMED_IAM \
  --no-fail-on-empty-changeset \
  --parameter-overrides \
    S3BucketName="${S3_BUCKET}" \
    TemporalExternalId="${TEMPORAL_EXTERNAL_ID}" \
    TemporalApiKeySecretArn="${TEMPORAL_API_KEY_SECRET_ARN}"

# ── Schema initialisation ──────────────────────────────────────────────────────
# Runs schema.sql against the Aurora cluster via the RDS Data API (no VPN/bastion
# required). CREATE TABLE IF NOT EXISTS + CREATE MATERIALIZED VIEW make this
# idempotent — safe to run on every deploy.

# echo "==> Reading stack outputs..."
# stack_output() {
#   aws cloudformation describe-stacks \
#     --stack-name "${STACK_NAME}" \
#     --region "${REGION}" \
#     --query "Stacks[0].Outputs[?OutputKey=='${1}'].OutputValue" \
#     --output text
# }

# CLUSTER_ARN=$(stack_output AuroraClusterArn)
# SECRET_ARN=$(stack_output DBCredentialsSecretArn)

# echo "==> Initialising database schema (idempotent)..."
# # Split schema.sql on ';', skip blank / comment-only statements, run each via
# # the Data API. The cluster must have EnableHttpEndpoint=true (set in the CF
# # template).
# while IFS= read -r -d ';' stmt; do
#   # Trim whitespace
#   stmt=$(printf '%s' "${stmt}" | sed 's/^[[:space:]]*//' | sed 's/[[:space:]]*$//')
#   # Drop comment-only and empty statements
#   stripped=$(printf '%s' "${stmt}" | sed 's/--[^\n]*//g' | tr -d '[:space:]')
#   [[ -z "${stripped}" ]] && continue

#   # --continue-after-timeout lets long DDL (ADD CONSTRAINT, CREATE INDEX) finish
#   # server-side even after the 45 s Data API limit.  Retry on ThrottlingException
#   # (Aurora Serverless scaling); treat 42P07 / StatementTimeoutException as non-fatal.
#   attempt=0
#   while true; do
#     attempt=$(( attempt + 1 ))
#     err_out=$(aws rds-data execute-statement \
#       --region "${REGION}" \
#       --resource-arn "${CLUSTER_ARN}" \
#       --secret-arn "${SECRET_ARN}" \
#       --database "fleetanalyzer" \
#       --continue-after-timeout \
#       --sql "${stmt}" \
#       --output text 2>&1) && break  # success — exit retry loop
#     # ThrottlingException: back off and retry (up to 5 attempts)
#     if grep -q 'ThrottlingException' <<< "${err_out}" && [[ ${attempt} -lt 5 ]]; then
#       echo "    throttled, retrying in ${attempt}s..."
#       sleep "${attempt}"
#       continue
#     fi
#     # Non-fatal errors: duplicate object or DDL running in background after timeout,
#     # or DROP type mismatch (plain view vs materialized view during migration).
#     if grep -qE 'already exists|42P07|StatementTimeoutException|is not a view|is not a materialized view' <<< "${err_out}"; then
#       break
#     fi
#     printf '%s\n' "${err_out}" >&2
#     exit 1
#   done
# done < schema.sql
# echo "    Schema OK"

# ── Lambda code update ─────────────────────────────────────────────────────────

echo "==> Updating Lambda code..."
aws lambda update-function-code \
  --function-name fleet-analyzer \
  --s3-bucket "${S3_BUCKET}" \
  --s3-key lambda/fleet-analyzer.zip \
  --region "${REGION}" \
  --output text > /dev/null

echo "==> Done."
