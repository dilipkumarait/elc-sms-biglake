#!/bin/bash
# =============================================================================
# 04_vacuum_delta.sh
# Runs Delta VACUUM on all tables to remove old pre-MERGE parquet files.
# IMPORTANT: Run this after each MERGE batch to keep BigLake reads clean.
#
# Why needed:
#   Delta MERGE writes new parquet files but marks old ones as "deleted"
#   in the _delta_log only. The old files still physically exist on GCS.
#   BigLake reads ALL parquet files → sees duplicates without VACUUM.
#   VACUUM physically deletes old files → BigLake sees only current data.
# =============================================================================
set -e

PROJECT="poc-for-gcp-497606"
BUCKET="elc-cdp-gcp"
REGION="us-central1"
CLUSTER="elc-cdp-cluster"

export DELTA_JARS="gs://${BUCKET}/jars/delta-core_2.12-2.1.0.jar,gs://${BUCKET}/jars/delta-storage-2.1.0.jar"
export DELTA_PY="gs://${BUCKET}/jars/delta_spark-2.1.0-py3-none-any.whl"
export SPARK_PROPS="spark.executor.memory=3g,spark.driver.memory=3g,spark.executor.cores=1,spark.sql.shuffle.partitions=4,spark.sql.adaptive.enabled=false,spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog,spark.databricks.delta.retentionDurationCheck.enabled=false"

# Upload vacuum script
cat > /tmp/vacuum_delta.py << 'PYEOF'
"""
Runs OPTIMIZE + VACUUM on all Delta tables.
OPTIMIZE: compacts small files → faster BigLake queries
VACUUM:   removes old pre-MERGE files → clean BigLake reads
"""
import argparse
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

parser = argparse.ArgumentParser()
parser.add_argument("--gcs_bucket", required=True)
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("Delta-VACUUM") \
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.databricks.delta.retentionDurationCheck.enabled",
            "false") \
    .getOrCreate()

tables = {
    "Staging": f"gs://{args.gcs_bucket}/delta/staging/sms_marketing_consent",
    "Silver":  f"gs://{args.gcs_bucket}/delta/silver/sms_marketing_consent",
}

for name, path in tables.items():
    try:
        print(f"\n{'='*50}")
        print(f"Processing {name}: {path}")

        dt = DeltaTable.forPath(spark, path)

        # OPTIMIZE — compacts small files
        print(f"  Running OPTIMIZE...")
        dt.optimize().executeCompaction()
        print(f"  ✅ OPTIMIZE complete")

        # VACUUM — removes old files (0 hours = remove all old files)
        # retentionDurationCheck disabled above to allow 0 hours
        print(f"  Running VACUUM (0 hours retention)...")
        dt.vacuum(0)
        print(f"  ✅ VACUUM complete")

        # Show history
        print(f"  Recent history:")
        dt.history(3).select("version","timestamp","operation") \
          .show(truncate=False)

    except Exception as e:
        print(f"  ❌ Error on {name}: {e}")

print("\n✅ OPTIMIZE + VACUUM complete on all tables")
spark.stop()
PYEOF

gcloud storage cp /tmp/vacuum_delta.py \
  gs://${BUCKET}/scripts/vacuum_delta.py

echo "Submitting VACUUM job..."
gcloud dataproc jobs submit pyspark \
  gs://${BUCKET}/scripts/vacuum_delta.py \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --jars=${DELTA_JARS} \
  --py-files=${DELTA_PY} \
  --properties="${SPARK_PROPS}" \
  -- \
  --gcs_bucket=${BUCKET}

echo "✅ VACUUM complete — BigLake tables now show clean data"
