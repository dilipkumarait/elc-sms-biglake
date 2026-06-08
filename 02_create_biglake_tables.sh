#!/bin/bash
# =============================================================================
# 02_create_biglake_tables.sh
# Creates BigLake external tables pointing at Delta files on GCS.
# When Spark writes new Delta files → BQ query sees them IMMEDIATELY.
# No manual refresh, no loading, no scheduling needed.
#
# How auto-refresh works:
#   BigLake is a LIVE POINTER to GCS files.
#   Every BQ query reads the GCS Parquet files directly at query time.
#   New files written by Spark → visible in next BQ query automatically.
#
# Important limitation:
#   BigLake reads ALL parquet files including pre-MERGE versions.
#   Run VACUUM after MERGE to remove old files → clean reads.
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
BUCKET="elc-cdp-gcp"
BQ_DATASET="elc_cdp_sms"
BQ_LOCATION="US"
CONNECTION_ID="biglake-connection"
FULL_CONNECTION="${PROJECT}.${BQ_LOCATION}.${CONNECTION_ID}"

# =============================================================================
echo ""
echo "=== STEP 1: Verify BigLake connection exists ==="
# =============================================================================
BL_SA=$(bq show --connection \
  --project_id=${PROJECT} \
  --location=${BQ_LOCATION} \
  ${CONNECTION_ID} \
  --format=json 2>/dev/null | \
  python3 -c "
import sys, json
d = json.load(sys.stdin)
print(d.get('cloudResource',{}).get('serviceAccountId','NOT_FOUND'))
" 2>/dev/null)

if [ "${BL_SA}" = "NOT_FOUND" ] || [ -z "${BL_SA}" ]; then
  echo "❌ BigLake connection not found. Run 00_setup.sh first."
  exit 1
fi

echo "✅ BigLake SA: ${BL_SA}"

# =============================================================================
echo ""
echo "=== STEP 2: Verify Delta files exist in Silver ==="
# =============================================================================
SILVER_FILES=$(gcloud storage ls \
  gs://${BUCKET}/delta/silver/sms_marketing_consent/ \
  2>/dev/null | grep -c ".parquet" || echo "0")

if [ "${SILVER_FILES}" = "0" ]; then
  echo "⚠️  No parquet files in Silver yet."
  echo "   Wait for Job 3 to complete its first MERGE then rerun."
  echo "   Check: gcloud storage ls gs://${BUCKET}/delta/silver/sms_marketing_consent/"
  exit 1
fi

echo "✅ Silver parquet files found: ${SILVER_FILES}"

# =============================================================================
echo ""
echo "=== STEP 3: Create BigLake external tables ==="
# =============================================================================

# Landing BigLake table
echo "Creating landing_biglake..."
bq query --use_legacy_sql=false \
"CREATE OR REPLACE EXTERNAL TABLE
  \`${PROJECT}.${BQ_DATASET}.landing_biglake\`
(
  value         STRING,
  source_system STRING,
  timestamp     TIMESTAMP,
  day           INT64,
  month         INT64,
  year          INT64
)
WITH CONNECTION \`${FULL_CONNECTION}\`
OPTIONS (
  format              = 'PARQUET',
  uris                = ['gs://${BUCKET}/delta/landing/sms_consent/year=*/*/*.parquet'],
  hive_partition_uri_prefix = 'gs://${BUCKET}/delta/landing/sms_consent',
  require_hive_partition_filter = false
)"
echo "✅ landing_biglake created"

# Staging BigLake table
echo "Creating staging_biglake..."
bq query --use_legacy_sql=false \
"CREATE OR REPLACE EXTERNAL TABLE
  \`${PROJECT}.${BQ_DATASET}.staging_biglake\`
(
  customer_id                             STRING,
  division_code                           INT64,
  source_system                           STRING,
  phone_number                            STRING,
  sms_marketing_consent_state             STRING,
  sms_marketing_consent_opt_in_level      STRING,
  sms_marketing_consent_updated_at        TIMESTAMP,
  sms_marketing_consent_collected_from    STRING,
  timestamp                               TIMESTAMP,
  day                                     INT64,
  month                                   INT64,
  year                                    INT64
)
WITH CONNECTION \`${FULL_CONNECTION}\`
OPTIONS (
  format              = 'PARQUET',
  uris                = ['gs://${BUCKET}/delta/staging/sms_marketing_consent/year=*/*/*.parquet'],
  hive_partition_uri_prefix = 'gs://${BUCKET}/delta/staging/sms_marketing_consent',
  require_hive_partition_filter = false
)"
echo "✅ staging_biglake created"

# Silver BigLake table
echo "Creating silver_biglake..."
bq query --use_legacy_sql=false \
"CREATE OR REPLACE EXTERNAL TABLE
  \`${PROJECT}.${BQ_DATASET}.silver_biglake\`
(
  customer_id                             STRING,
  division_code                           INT64,
  source_system                           STRING,
  phone_number                            STRING,
  sms_marketing_consent_state             STRING,
  sms_marketing_consent_opt_in_level      STRING,
  sms_marketing_consent_updated_at        TIMESTAMP,
  sms_marketing_consent_collected_from    STRING,
  timestamp                               TIMESTAMP,
  day                                     INT64,
  month                                   INT64,
  year                                    INT64
)
WITH CONNECTION \`${FULL_CONNECTION}\`
OPTIONS (
  format              = 'PARQUET',
  uris                = ['gs://${BUCKET}/delta/silver/sms_marketing_consent/*.parquet'],
  require_hive_partition_filter = false
)"
echo "✅ silver_biglake created"

# =============================================================================
echo ""
echo "=== STEP 4: Test BigLake queries ==="
# =============================================================================
echo "Landing count:"
bq query --use_legacy_sql=false \
"SELECT COUNT(*) AS records FROM \`${PROJECT}.${BQ_DATASET}.landing_biglake\`"

echo "Staging count:"
bq query --use_legacy_sql=false \
"SELECT COUNT(*) AS records FROM \`${PROJECT}.${BQ_DATASET}.staging_biglake\`"

echo "Silver count:"
bq query --use_legacy_sql=false \
"SELECT COUNT(*) AS records FROM \`${PROJECT}.${BQ_DATASET}.silver_biglake\`"

echo ""
echo "Silver consent breakdown:"
bq query --use_legacy_sql=false \
"SELECT
  sms_marketing_consent_state,
  COUNT(*) AS count
FROM \`${PROJECT}.${BQ_DATASET}.silver_biglake\`
GROUP BY 1
ORDER BY 2 DESC"

echo ""
echo "==================================================================="
echo "✅ BigLake tables ready — auto-refresh on every query!"
echo ""
echo "Tables created:"
echo "  ${PROJECT}.${BQ_DATASET}.landing_biglake"
echo "  ${PROJECT}.${BQ_DATASET}.staging_biglake"
echo "  ${PROJECT}.${BQ_DATASET}.silver_biglake"
echo ""
echo "How auto-refresh works:"
echo "  Every SELECT query reads live GCS files — no refresh needed"
echo "  New Spark writes appear in next BQ query automatically"
echo ""
echo "Note: After Delta MERGE, run VACUUM to clean old files:"
echo "  ./04_vacuum_delta.sh"
echo "==================================================================="
