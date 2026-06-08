"""
03_sms_staging_to_silver.py — GCP Dataproc
SMS Staging → Silver with double Delta MERGE

Fixes applied vs original Databricks notebook:
  ✅ No src.* dependency (ModuleNotFoundError: No module named 'src')
  ✅ dbutils.widgets → argparse
  ✅ readStream.table() → readStream.format('delta').load(gcs_path)
  ✅ DeltaTable.forName() → DeltaTable.forPath() — needs GCS path
  ✅ F.right() → F.expr("right(col,10)") — F.right() not in PySpark 3.3
  ✅ Silver table auto-created if not exists (DeltaTable.forPath fails on empty)
  ✅ Checkpoint cleared on resubmit via 05_resubmit.sh
  ✅ Delta SparkSession extensions configured
  ✅ --py-files required for this script (uses DeltaTable Python API)
"""
import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, TimestampType
)
from delta.tables import DeltaTable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("sms-staging-to-silver")

SILVER_SCHEMA = StructType([
    StructField("customer_id",
                StringType(),    True),
    StructField("division_code",
                IntegerType(),   True),
    StructField("source_system",
                StringType(),    True),
    StructField("phone_number",
                StringType(),    True),
    StructField("sms_marketing_consent_state",
                StringType(),    True),
    StructField("sms_marketing_consent_opt_in_level",
                StringType(),    True),
    StructField("sms_marketing_consent_updated_at",
                TimestampType(), True),
    StructField("sms_marketing_consent_collected_from",
                StringType(),    True),
    StructField("timestamp",
                TimestampType(), True),
    StructField("day",
                IntegerType(),   True),
    StructField("month",
                IntegerType(),   True),
    StructField("year",
                IntegerType(),   True),
])


def get_spark(gcs_bucket: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName("SMS-Staging-to-Silver")
        .config("temporaryGcsBucket", gcs_bucket)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def ensure_silver_exists(spark: SparkSession, silver_path: str):
    """
    Pre-create empty Silver Delta table if it doesn't exist.
    DeltaTable.forPath() fails if table doesn't exist yet.
    """
    if not DeltaTable.isDeltaTable(spark, silver_path):
        logger.info(f"Silver table not found — creating at {silver_path}")
        (
            spark.createDataFrame([], SILVER_SCHEMA)
            .write
            .format("delta")
            .mode("overwrite")
            .save(silver_path)
        )
        logger.info("✅ Silver table created")
    else:
        logger.info(f"✅ Silver table exists at {silver_path}")


def make_batch_handler(spark: SparkSession,
                       silver_path: str,
                       staging_path: str):

    def process_batch(batch_df, batch_id: int):
        try:
            # Load Silver as DeltaTable
            # Replaces: DeltaTable.forName(spark, TARGET_TABLE)
            target = DeltaTable.forPath(spark, silver_path)

            # ── Dedup within batch ─────────────────────────────────────────
            # Fix: F.right() does NOT exist in PySpark 3.3
            # Databricks has it but open-source Spark does not
            # Use F.expr("right(col, N)") instead — works in SQL expression
            w = Window.partitionBy(
                F.expr("right(phone_number, 10)"),  # ← fixed
                "division_code"
            ).orderBy(F.desc("sms_marketing_consent_updated_at"))

            batch_df = (
                batch_df
                .withColumn("rn", F.row_number().over(w))
                .filter(F.col("rn") == 1)
                .drop("rn")
            )

            count = batch_df.count()
            logger.info(
                f"[Batch {batch_id}] Records after dedup: {count}"
            )

            if count == 0:
                logger.info(f"[Batch {batch_id}] Empty — skipping")
                return

            # ── MERGE 1: insert new phone+division combos ──────────────────
            # right() in merge condition string is SQL → works fine ✅
            logger.info(f"[Batch {batch_id}] MERGE 1 — insert new...")
            (
                target.alias("target")
                .merge(
                    batch_df.alias("source"),
                    """right(target.phone_number, 10)
                           = right(source.phone_number, 10)
                    and target.division_code = source.division_code"""
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
            logger.info(f"[Batch {batch_id}] MERGE 1 complete ✅")

            # ── MERGE 2: update only if consent state changed AND newer ─────
            # Exact logic from Databricks notebook preserved
            logger.info(f"[Batch {batch_id}] MERGE 2 — update changed...")
            (
                target.alias("target")
                .merge(
                    batch_df.alias("source"),
                    """right(target.phone_number, 10)
                           = right(source.phone_number, 10)
                    and target.division_code = source.division_code
                    and lower(source.sms_marketing_consent_state)
                        <> lower(target.sms_marketing_consent_state)
                    and source.sms_marketing_consent_updated_at
                        > target.sms_marketing_consent_updated_at"""
                )
                .whenMatchedUpdateAll()
                .execute()
            )
            logger.info(f"[Batch {batch_id}] MERGE 2 complete ✅")
            logger.info(f"[Batch {batch_id}] Done ✅")

        except Exception as e:
            logger.error(
                f"[Batch {batch_id}] Failed: {e}",
                exc_info=True
            )
            raise

    return process_batch


def main():
    parser = argparse.ArgumentParser(
        description="SMS Staging → Silver double MERGE (GCP Dataproc)"
    )
    parser.add_argument("--project",            required=True)
    parser.add_argument("--gcs_bucket",         required=True)
    parser.add_argument("--staging_delta_path", required=True)
    parser.add_argument("--silver_delta_path",  required=True)
    parser.add_argument("--checkpoint_path",    required=True)
    parser.add_argument("--job_name",
                        default="sms_staging_to_silver")
    parser.add_argument("--environment",        default="poc")
    args = parser.parse_args()

    spark = get_spark(args.gcs_bucket)

    # Pre-create Silver table if not exists
    ensure_silver_exists(spark, args.silver_delta_path)

    # Read Staging as stream
    # Replaces: spark.readStream.table(LANDING_TABLE)
    df = (
        spark.readStream
        .format("delta")
        .option("ignoreDeletes",     "true")
        .option("skipChangeCommits", "true")
        .load(args.staging_delta_path)
    )

    logger.info(f"Source : {args.staging_delta_path}")
    logger.info(f"Silver : {args.silver_delta_path}")

    query = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .queryName("sms_staging_to_silver")
        .foreachBatch(
            make_batch_handler(
                spark,
                args.silver_delta_path,
                args.staging_delta_path
            )
        )
        .option("checkpointLocation", args.checkpoint_path)
        .start()
    )

    logger.info("✅ SMS Staging → Silver streaming started")
    query.awaitTermination()


if __name__ == "__main__":
    main()
