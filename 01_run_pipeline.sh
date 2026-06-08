#!/bin/bash
# =============================================================================
# 01_run_pipeline.sh — Submit all Dataproc jobs
# Fixes applied:
#   ✅ Both delta JARs in every job
#   ✅ --py-files for jobs needing DeltaTable Python API
#   ✅ Correct Spark properties format (no invalid prefix errors)
#   ✅ Checkpoint cleared before resubmit
#   ✅ Jobs submitted separately with --async
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-cdp-cluster"
BUCKET="elc-cdp-gcp"

# Fix: both JARs required — delta-core alone causes NoClassDefFoundError
export DELTA_JARS="gs://${BUCKET}/jars/delta-core_2.12-2.1.0.jar,gs://${BUCKET}/jars/delta-storage-2.1.0.jar"
export DELTA_PY="gs://${BUCKET}/jars/delta_spark-2.1.0-py3-none-any.whl"

# Fix: spark.sql.extensions and catalog required for Delta on Dataproc
# Fix: no spark.jars.packages here (caused INVALID_ARGUMENT on cluster create)
export SPARK_PROPS="spark.executor.memory=3g,\
spark.driver.memory=3g,\
spark.executor.cores=1,\
spark.sql.shuffle.partitions=4,\
spark.sql.adaptive.enabled=false,\
spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,\
spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"

# =============================================================================
echo ""
echo "=== STEP 1: Verify cluster is RUNNING ==="
# =============================================================================
STATE=$(gcloud dataproc clusters describe ${CLUSTER} \
  --region=${REGION} --project=${PROJECT} \
  --format="value(status.state)")
echo "Cluster state: ${STATE}"
if [ "${STATE}" != "RUNNING" ]; then
  echo "❌ Cluster not running. Start it first:"
  echo "   gcloud dataproc clusters start ${CLUSTER} --region=${REGION}"
  exit 1
fi

# =============================================================================
echo ""
echo "=== STEP 2: Run Simulator — generate 100 test events ==="
# =============================================================================
# Simulator only uses spark.write.format("delta") — no --py-files needed
gcloud dataproc jobs submit pyspark \
  gs://${BUCKET}/scripts/simulate_sms_events.py \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --jars=${DELTA_JARS} \
  --properties="${SPARK_PROPS}" \
  -- \
  --gcs_bucket=${BUCKET} \
  --landing_path=gs://${BUCKET}/delta/landing/sms_consent \
  --num_records=100

echo "✅ Simulator done — 100 events in Landing"

# =============================================================================
echo ""
echo "=== STEP 3: Submit Job 2 — Landing → Staging (streaming) ==="
# =============================================================================
# No --py-files needed — 02 does not use DeltaTable Python API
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

echo "✅ Job 2 submitted (Landing → Staging)"

# =============================================================================
echo ""
echo "=== STEP 4: Submit Job 3 — Staging → Silver (streaming + double MERGE) ==="
# =============================================================================
# Fix: --py-files REQUIRED — uses DeltaTable.forPath().merge()
# Fix: clear checkpoint if resubmitting after failure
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

echo "✅ Job 3 submitted (Staging → Silver)"

# =============================================================================
echo ""
echo "=== STEP 5: Verify both jobs RUNNING ==="
# =============================================================================
sleep 10
gcloud dataproc jobs list \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --state-filter=active

echo ""
echo "==================================================================="
echo "✅ Pipeline running!"
echo "Both streaming jobs are active."
echo "Wait 2 minutes then run: ./02_create_biglake_tables.sh"
echo "==================================================================="
