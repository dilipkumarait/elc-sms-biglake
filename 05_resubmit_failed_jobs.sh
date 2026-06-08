#!/bin/bash
# =============================================================================
# 05_resubmit_failed_jobs.sh
# Use this when jobs fail and need to be resubmitted.
# Fix: always clear checkpoint before resubmit to avoid state conflicts.
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-cdp-cluster"
BUCKET="elc-cdp-gcp"

export DELTA_JARS="gs://${BUCKET}/jars/delta-core_2.12-2.1.0.jar,gs://${BUCKET}/jars/delta-storage-2.1.0.jar"
export DELTA_PY="gs://${BUCKET}/jars/delta_spark-2.1.0-py3-none-any.whl"
export SPARK_PROPS="spark.executor.memory=3g,spark.driver.memory=3g,spark.executor.cores=1,spark.sql.shuffle.partitions=4,spark.sql.adaptive.enabled=false,spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"

echo "Which job to resubmit?"
echo "  1) Job 2 — Landing → Staging"
echo "  2) Job 3 — Staging → Silver"
echo "  3) Both"
read -p "Enter 1, 2, or 3: " CHOICE

# Kill all active jobs first
echo "Killing active jobs..."
for job in $(gcloud dataproc jobs list \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --state-filter=active \
  --format="value(reference.jobId)"); do
  gcloud dataproc jobs kill ${job} \
    --region=${REGION} \
    --project=${PROJECT} --quiet
  echo "  Killed: ${job}"
done
echo "✅ All jobs killed"

if [ "$CHOICE" = "1" ] || [ "$CHOICE" = "3" ]; then
  # Clear Job 2 checkpoint
  echo "Clearing Job 2 checkpoint..."
  gcloud storage rm -r \
    gs://${BUCKET}/checkpoints/02_sms_landing_to_staging/ \
    2>/dev/null || true
  echo "✅ Checkpoint cleared"

  # Resubmit Job 2
  gcloud dataproc jobs submit pyspark \
    gs://${BUCKET}/scripts/02_sms_landing_to_staging.py \
    --cluster=${CLUSTER} \
    --region=${REGION} \
    --project=${PROJECT} \
    --async \
    --jars=${DELTA_JARS} \
    --properties="${SPARK_PROPS}" \
    -- \
    --project=${PROJECT} \
    --gcs_bucket=${BUCKET} \
    --landing_delta_path=gs://${BUCKET}/delta/landing/sms_consent \
    --staging_delta_path=gs://${BUCKET}/delta/staging/sms_marketing_consent \
    --checkpoint_path=gs://${BUCKET}/checkpoints/02_sms_landing_to_staging \
    --job_name=sms_landing_to_staging
  echo "✅ Job 2 resubmitted"
fi

if [ "$CHOICE" = "2" ] || [ "$CHOICE" = "3" ]; then
  # Clear Job 3 checkpoint
  echo "Clearing Job 3 checkpoint..."
  gcloud storage rm -r \
    gs://${BUCKET}/checkpoints/03_sms_staging_to_silver/ \
    2>/dev/null || true
  echo "✅ Checkpoint cleared"

  # Resubmit Job 3 — needs --py-files for DeltaTable Python API
  gcloud dataproc jobs submit pyspark \
    gs://${BUCKET}/scripts/03_sms_staging_to_silver.py \
    --cluster=${CLUSTER} \
    --region=${REGION} \
    --project=${PROJECT} \
    --async \
    --jars=${DELTA_JARS} \
    --py-files=${DELTA_PY} \
    --properties="${SPARK_PROPS}" \
    -- \
    --project=${PROJECT} \
    --gcs_bucket=${BUCKET} \
    --staging_delta_path=gs://${BUCKET}/delta/staging/sms_marketing_consent \
    --silver_delta_path=gs://${BUCKET}/delta/silver/sms_marketing_consent \
    --checkpoint_path=gs://${BUCKET}/checkpoints/03_sms_staging_to_silver \
    --job_name=sms_staging_to_silver \
    --environment=poc
  echo "✅ Job 3 resubmitted"
fi

echo ""
echo "Active jobs:"
gcloud dataproc jobs list \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --state-filter=active
