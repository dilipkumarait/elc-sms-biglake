#!/bin/bash
# =============================================================================
# 00_setup.sh — ELC SMS CDP POC — Complete Setup
# ALL known errors from implementation fixed:
#   ✅ Bucket created BEFORE folders
#   ✅ No --properties with spark.jars.packages (caused parse error)
#   ✅ Delta JARs downloaded from Maven (gs://spark-lib/delta/ does not exist)
#   ✅ Both delta-core AND delta-storage JARs included
#   ✅ delta-spark Python wheel downloaded and uploaded
#   ✅ BigLake connection created for Delta → BigQuery auto-refresh
#   ✅ BQ dataset created before tables
#   ✅ No src.* dependencies in POC scripts
# =============================================================================
set -e

# ── CONFIG ────────────────────────────────────────────────────────────────────
PROJECT="poc-for-gcp-497606"
REGION="us-central1"
ZONE="us-central1-a"
CLUSTER="elc-cdp-cluster"
BUCKET="elc-cdp-gcp"
BQ_DATASET="elc_cdp_sms"

LANDING_PATH="gs://${BUCKET}/delta/landing/sms_consent"
STAGING_PATH="gs://${BUCKET}/delta/staging/sms_marketing_consent"
SILVER_PATH="gs://${BUCKET}/delta/silver/sms_marketing_consent"

# =============================================================================
echo ""
echo "=== PHASE 1: Enable APIs ==="
# =============================================================================
gcloud services enable \
  dataproc.googleapis.com \
  bigquery.googleapis.com \
  storage.googleapis.com \
  secretmanager.googleapis.com \
  bigqueryconnection.googleapis.com \
  --project=${PROJECT}
echo "✅ APIs enabled"

# =============================================================================
echo ""
echo "=== PHASE 2: Create GCS Bucket ==="
# =============================================================================
# Fix: create bucket FIRST before any gcloud storage cp commands
if gcloud storage buckets describe gs://${BUCKET} \
    --project=${PROJECT} &>/dev/null; then
  echo "⏭️  Bucket already exists: gs://${BUCKET}"
else
  gcloud storage buckets create gs://${BUCKET} \
    --location=${REGION} \
    --project=${PROJECT}
  echo "✅ Bucket created: gs://${BUCKET}"
fi

# =============================================================================
echo ""
echo "=== PHASE 3: Create GCS Folder Structure ==="
# =============================================================================
for path in \
  "delta/landing/sms_consent" \
  "delta/staging/sms_marketing_consent" \
  "delta/silver/sms_marketing_consent" \
  "checkpoints/02_sms_landing_to_staging" \
  "checkpoints/03_sms_staging_to_silver" \
  "scripts" \
  "jars"; do
  gcloud storage cp /dev/null "gs://${BUCKET}/${path}/.keep" \
    --project=${PROJECT} 2>/dev/null || true
  echo "  ✅ gs://${BUCKET}/${path}"
done

# =============================================================================
echo ""
echo "=== PHASE 4: Download Delta JARs from Maven ==="
# =============================================================================
# Fix: gs://spark-lib/delta/ does NOT exist — must use Maven Central
cd /tmp

if [ ! -f "delta-core_2.12-2.1.0.jar" ]; then
  echo "Downloading delta-core..."
  wget -q --show-progress \
    https://repo1.maven.org/maven2/io/delta/delta-core_2.12/2.1.0/delta-core_2.12-2.1.0.jar
fi

if [ ! -f "delta-storage-2.1.0.jar" ]; then
  echo "Downloading delta-storage..."
  wget -q --show-progress \
    https://repo1.maven.org/maven2/io/delta/delta-storage/2.1.0/delta-storage-2.1.0.jar
fi

if [ ! -f "delta_spark-2.1.0-py3-none-any.whl" ]; then
  echo "Downloading delta-spark wheel..."
  # Fix: pip download --break-system-packages is invalid for download command
  pip download delta-spark==2.1.0 --no-deps -d /tmp/ 2>/dev/null || \
  wget -q --show-progress \
    "https://files.pythonhosted.org/packages/py3/d/delta_spark/delta_spark-2.1.0-py3-none-any.whl"
fi

echo "✅ JARs and wheel downloaded:"
ls -lh /tmp/delta-core_2.12-2.1.0.jar \
        /tmp/delta-storage-2.1.0.jar \
        /tmp/delta_spark-2.1.0-py3-none-any.whl

# Upload all 3 to GCS
gcloud storage cp \
  /tmp/delta-core_2.12-2.1.0.jar \
  /tmp/delta-storage-2.1.0.jar \
  /tmp/delta_spark-2.1.0-py3-none-any.whl \
  gs://${BUCKET}/jars/

echo "✅ JARs uploaded to gs://${BUCKET}/jars/"
gcloud storage ls gs://${BUCKET}/jars/

# =============================================================================
echo ""
echo "=== PHASE 5: Create Dataproc Cluster ==="
# =============================================================================
# Fix: removed --properties spark.jars.packages (caused INVALID_ARGUMENT error)
# Fix: no inline echo inside gcloud command (caused parse error)
CLUSTER_STATE=$(gcloud dataproc clusters describe ${CLUSTER} \
  --region=${REGION} --project=${PROJECT} \
  --format="value(status.state)" 2>/dev/null || echo "NOT_FOUND")

if [ "${CLUSTER_STATE}" = "NOT_FOUND" ]; then
  echo "Creating cluster ${CLUSTER}..."
  gcloud dataproc clusters create ${CLUSTER} \
    --project=${PROJECT} \
    --region=${REGION} \
    --zone=${ZONE} \
    --master-machine-type=n1-standard-4 \
    --master-boot-disk-size=100GB \
    --num-workers=2 \
    --worker-machine-type=n1-standard-4 \
    --worker-boot-disk-size=100GB \
    --image-version=2.1-debian11 \
    --optional-components=JUPYTER \
    --enable-component-gateway \
    --scopes=cloud-platform \
    --bucket=${BUCKET} \
    --max-idle=4h
  echo "✅ Cluster created"
elif [ "${CLUSTER_STATE}" = "STOPPED" ]; then
  gcloud dataproc clusters start ${CLUSTER} \
    --region=${REGION} --project=${PROJECT}
  echo "✅ Cluster started"
else
  echo "✅ Cluster is ${CLUSTER_STATE}"
fi

# =============================================================================
echo ""
echo "=== PHASE 6: Create AES Secret ==="
# =============================================================================
if gcloud secrets describe elc-cdp-aes-dek \
    --project=${PROJECT} &>/dev/null; then
  echo "⏭️  Secret already exists"
else
  python3 -c "
import os, base64
key = os.urandom(32)
print(base64.b64encode(key).decode(), end='')
" | gcloud secrets create elc-cdp-aes-dek \
    --data-file=- \
    --project=${PROJECT}
  echo "✅ Secret created"
fi

# =============================================================================
echo ""
echo "=== PHASE 7: Create BigQuery Dataset ==="
# =============================================================================
# Fix: create dataset BEFORE creating tables (dataset not found error)
if bq ls --project=${PROJECT} ${BQ_DATASET} &>/dev/null; then
  echo "⏭️  Dataset already exists: ${BQ_DATASET}"
else
  bq mk --dataset \
    --location=US \
    --description="ELC CDP SMS Pipeline with BigLake" \
    ${PROJECT}:${BQ_DATASET}
  echo "✅ Dataset created: ${BQ_DATASET}"
fi

# =============================================================================
echo ""
echo "=== PHASE 8: Upload Pipeline Scripts ==="
# =============================================================================
SCRIPT_DIR="$(dirname "$0")"
gcloud storage cp \
  ${SCRIPT_DIR}/02_sms_landing_to_staging.py \
  ${SCRIPT_DIR}/03_sms_staging_to_silver.py \
  ${SCRIPT_DIR}/simulate_sms_events.py \
  ${SCRIPT_DIR}/validate.py \
  gs://${BUCKET}/scripts/

echo "✅ All scripts uploaded"
gcloud storage ls gs://${BUCKET}/scripts/

# =============================================================================
echo ""
echo "=== PHASE 9: Create BigLake Connection ==="
# =============================================================================
BQ_LOCATION="US"
CONNECTION_ID="biglake-connection"

CONNECTION_EXISTS=$(bq show --connection \
  --project_id=${PROJECT} \
  --location=${BQ_LOCATION} \
  ${CONNECTION_ID} 2>/dev/null | grep -c "serviceAccountId" || echo "0")

if [ "${CONNECTION_EXISTS}" = "0" ]; then
  bq mk --connection \
    --location=${BQ_LOCATION} \
    --project_id=${PROJECT} \
    --connection_type=CLOUD_RESOURCE \
    ${CONNECTION_ID}
  echo "✅ BigLake connection created"
else
  echo "⏭️  BigLake connection already exists"
fi

# Get service account from connection
BL_SA=$(bq show --connection \
  --project_id=${PROJECT} \
  --location=${BQ_LOCATION} \
  ${CONNECTION_ID} \
  --format=json 2>/dev/null | \
  python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('cloudResource',{}).get('serviceAccountId',''))" 2>/dev/null)

if [ -n "${BL_SA}" ]; then
  echo "BigLake SA: ${BL_SA}"
  # Grant GCS read to BigLake SA
  gcloud storage buckets add-iam-policy-binding \
    gs://${BUCKET} \
    --member="serviceAccount:${BL_SA}" \
    --role="roles/storage.objectViewer" \
    --project=${PROJECT}
  echo "✅ GCS read granted to BigLake SA"
else
  echo "⚠️  Could not get BigLake SA — run Phase 9b manually"
fi

# =============================================================================
echo ""
echo "==================================================================="
echo "✅ SETUP COMPLETE"
echo "==================================================================="
echo ""
echo "Next steps:"
echo "  1. Run: ./01_run_pipeline.sh"
echo "  2. Wait 2 minutes"
echo "  3. Run: ./02_create_biglake_tables.sh"
echo "  4. Run: ./03_validate.sh"
echo ""
echo "Config:"
echo "  DELTA_JARS=gs://${BUCKET}/jars/delta-core_2.12-2.1.0.jar,gs://${BUCKET}/jars/delta-storage-2.1.0.jar"
echo "  DELTA_PY=gs://${BUCKET}/jars/delta_spark-2.1.0-py3-none-any.whl"
