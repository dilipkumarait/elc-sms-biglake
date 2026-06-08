"""
02_sms_landing_to_staging.py — GCP Dataproc
SMS Landing → Staging streaming job

Fixes applied vs original Databricks notebook:
  ✅ No src.* dependency (ModuleNotFoundError: No module named 'src')
  ✅ dbutils.widgets → argparse
  ✅ readStream.table() → readStream.format('delta').load(gcs_path)
  ✅ saveAsTable() → .format('delta').save(gcs_path)
  ✅ checkpointLocation DBFS → GCS path
  ✅ Delta SparkSession extensions configured
  ✅ No F.right() (not in PySpark 3.3) — not needed in this script
"""
import argparse
import logging
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger("sms-landing-to-staging")

# ── JSON schema (exact from Databricks notebook) ──────────────────────────────
smsConsentSchema = T.StructType([
    T.StructField("state",                  T.StringType()),
    T.StructField("opt_in_level",           T.StringType()),
    T.StructField("consent_updated_at",     T.StringType()),
    T.StructField("consent_collected_from", T.StringType()),
])
recordSchema = T.StructType([
    T.StructField("id",                    T.StringType()),
    T.StructField("phone",                 T.StringType()),
    T.StructField("sms_marketing_consent", smsConsentSchema),
])
wrapperSchema = T.StructType([
    T.StructField("data",       recordSchema,  nullable=False),
    T.StructField("Attributes", T.MapType(T.StringType(), T.StringType()),
                  nullable=True),
])


def get_spark(gcs_bucket: str) -> SparkSession:
    return (
        SparkSession.builder
        .appName("SMS-Landing-to-Staging")
        .config("temporaryGcsBucket", gcs_bucket)
        # Required for Delta Lake on Dataproc (not on Databricks)
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def make_batch_handler(staging_path: str, landing_path: str):

    def parse_map_and_save(batch_df, batch_id: int):
        try:
            count = batch_df.count()
            logger.info(f"[Batch {batch_id}] Incoming records: {count}")

            if count == 0:
                logger.info(f"[Batch {batch_id}] Empty batch — skipping")
                return

            # ── Parse JSON value field ─────────────────────────────────────
            parsed = (
                batch_df
                .select(
                    F.from_json(F.col("value"), wrapperSchema).alias("w")
                )
                .where(F.col("w").isNotNull())
            )

            sms_df = parsed.select(F.col("w.data").alias("data"))

            # ── Map to staging columns ─────────────────────────────────────
            current_ts = F.current_timestamp()
            mapped = sms_df.select(
                F.col("data.id")
                    .alias("customer_id"),
                F.lit(26)
                    .alias("division_code"),        # 26 = UK/TF
                F.lit("SHOPIFY")
                    .alias("source_system"),
                F.col("data.phone")
                    .alias("phone_number"),
                F.col("data.sms_marketing_consent.state")
                    .alias("sms_marketing_consent_state"),
                F.col("data.sms_marketing_consent.opt_in_level")
                    .alias("sms_marketing_consent_opt_in_level"),
                # Fix ISO8601 "Z" → "+00:00" before TIMESTAMP cast
                F.to_timestamp(
                    F.regexp_replace(
                        F.col("data.sms_marketing_consent.consent_updated_at"),
                        "Z$", "+00:00"
                    )
                ).alias("sms_marketing_consent_updated_at"),
                F.col("data.sms_marketing_consent.consent_collected_from")
                    .alias("sms_marketing_consent_collected_from"),
                current_ts
                    .alias("timestamp"),
                F.dayofmonth(current_ts).alias("day"),
                F.month(current_ts)    .alias("month"),
                F.year(current_ts)     .alias("year"),
            )

            record_count = mapped.count()
            logger.info(f"[Batch {batch_id}] Mapped records: {record_count}")

            if record_count == 0:
                logger.info(f"[Batch {batch_id}] No valid records — skipping")
                return

            # ── Write to GCS Delta Staging ─────────────────────────────────
            # Replaces: saveAsTable() — needs GCS path not Hive table name
            (
                mapped.write
                .format("delta")
                .mode("append")
                .partitionBy("year", "month", "day")
                .option("mergeSchema", "true")
                .save(staging_path)
            )

            logger.info(
                f"[Batch {batch_id}] ✅ Written {record_count} rows"
                f" → {staging_path}"
            )

        except Exception as e:
            logger.error(f"[Batch {batch_id}] Failed: {e}", exc_info=True)
            raise

    return parse_map_and_save


def main():
    parser = argparse.ArgumentParser(
        description="SMS Landing → Staging (GCP Dataproc)"
    )
    parser.add_argument("--project",             required=True)
    parser.add_argument("--gcs_bucket",          required=True)
    parser.add_argument("--landing_delta_path",  required=True)
    parser.add_argument("--staging_delta_path",  required=True)
    parser.add_argument("--checkpoint_path",     required=True)
    parser.add_argument("--job_name",
                        default="sms_landing_to_staging")
    args = parser.parse_args()

    spark = get_spark(args.gcs_bucket)

    # Read Delta Landing as stream
    # Replaces: spark.readStream.table(LANDING_TABLE)
    source_stream = (
        spark.readStream
        .format("delta")
        .option("ignoreDeletes",     "true")
        .option("skipChangeCommits", "true")
        .load(args.landing_delta_path)
        .select("value")
    )

    logger.info(f"Source : {args.landing_delta_path}")
    logger.info(f"Target : {args.staging_delta_path}")

    query = (
        source_stream.writeStream
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint_path)
        .foreachBatch(
            make_batch_handler(
                args.staging_delta_path,
                args.landing_delta_path
            )
        )
        .start()
    )

    logger.info("✅ SMS Landing → Staging streaming started")
    query.awaitTermination()


if __name__ == "__main__":
    main()
