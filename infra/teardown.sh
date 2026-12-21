#!/usr/bin/env bash
# Usage: infra/teardown.sh   (settings: infra/env.sh and .env; deletes ALL data in every bucket)
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/env.sh
: "${BUCKET:?}" "${ATHENA_BUCKET:?}"
STACK="${STACK:-nyc-taxi-pipeline}"
for b in "$BUCKET" "$ATHENA_BUCKET" "${BUCKET}-dashboard" "${BUCKET}-artifacts"; do
  aws s3 rm "s3://$b" --recursive || true
done
# Tables are created by the jobs and src/lib/ddl.sql (run by the dashboard Lambda), not the stack: drop them so the database can be deleted.
# delete-table also removes the view fact_zone_month (DROP VIEW is only needed in Athena SQL).
for t in trips_clean fact_trips_hourly fact_zone_month dim_zone dq_reports; do
  aws glue delete-table --database-name nyc_taxi --name "$t" 2>/dev/null || true
done
aws cloudformation delete-stack --stack-name "$STACK" --region us-east-1
aws cloudformation wait stack-delete-complete --stack-name "$STACK" --region us-east-1
aws s3 rb "s3://${BUCKET}-artifacts" || true
