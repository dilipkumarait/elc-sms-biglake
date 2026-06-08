# ELC SMS CDP POC — GCP Dataproc + Delta Lake + BigLake
## Complete corrected project with all implementation errors fixed

---

## Architecture

```
Shopify SMS Events (simulated)
        ↓
Delta Landing (GCS)
gs://elc-cdp-gcp/delta/landing/sms_consent/
        ↓  readStream.format("delta")
Job 2: 02_sms_landing_to_staging.py  [Spark Structured Streaming]
  Parse JSON → map fields → write Delta Staging
        ↓
Delta Staging (GCS)
gs://elc-cdp-gcp/delta/staging/sms_marketing_consent/
        ↓  readStream.format("delta")
Job 3: 03_sms_staging_to_silver.py   [Spark Structured Streaming]
  Dedup by right(phone,10) + division_code
  MERGE 1: insert new phones
  MERGE 2: update if consent changed AND newer timestamp
        ↓
Delta Silver (GCS)
gs://elc-cdp-gcp/delta/silver/sms_marketing_consent/
        ↓  BigLake (live pointer — auto-refresh)
BigQuery BigLake Tables
  elc_cdp_sms.landing_biglake   ← reads GCS files on every query
  elc_cdp_sms.staging_biglake   ← reads GCS files on every query
  elc_cdp_sms.silver_biglake    ← reads GCS files on every query
```

---

## How BigLake Auto-Refresh Works

```
BigLake = a LIVE POINTER to GCS Parquet files.

When Spark writes new Delta files via MERGE:
  gs://elc-cdp-gcp/delta/silver/part-00001.parquet  ← new file

Next BigQuery query:
  SELECT * FROM silver_biglake
  → BigQuery reads ALL parquet files at query time
  → New file included automatically ✅
  → No loading, no refresh, no scheduling needed

After MERGE — run VACUUM to clean old pre-MERGE files:
  ./04_vacuum_delta.sh
  → Physically deletes old files
  → BigLake reads only current data ✅
```

---

## Run Order

```bash
chmod +x *.sh

# Step 1 — One-time setup (bucket, JARs, cluster, BQ dataset, BigLake)
./00_setup.sh

# Step 2 — Start pipeline + send test events
./01_run_pipeline.sh

# Step 3 — Wait 2 minutes for Silver MERGE to complete

# Step 4 — Create BigLake tables
./02_create_biglake_tables.sh

# Step 5 — Validate everything
./03_validate.sh

# Step 6 — Clean Delta files for clean BigLake reads
./04_vacuum_delta.sh

# Step 7 — Shutdown when done
./06_shutdown.sh
```

---

## Files

| File | Purpose |
|------|---------|
| `00_setup.sh` | One-time setup: bucket, JARs, cluster, secret, BQ, BigLake |
| `01_run_pipeline.sh` | Submit simulator + Job 2 + Job 3 |
| `02_create_biglake_tables.sh` | Create BigLake external tables |
| `03_validate.sh` | Full end-to-end validation |
| `04_vacuum_delta.sh` | OPTIMIZE + VACUUM Delta tables |
| `05_resubmit_failed_jobs.sh` | Kill + clear checkpoint + resubmit |
| `06_shutdown.sh` | Kill jobs + stop cluster |
| `02_sms_landing_to_staging.py` | Spark Structured Streaming job |
| `03_sms_staging_to_silver.py` | Spark Structured Streaming job + double MERGE |
| `simulate_sms_events.py` | Test data generator |
| `validate.py` | Spark validation script |

---

## All Errors Fixed

| # | Error | Fix Applied |
|---|-------|-------------|
| 1 | GCS bucket 404 on upload | `00_setup.sh` creates bucket BEFORE any uploads |
| 2 | `--properties spark.jars.packages` INVALID_ARGUMENT | Removed — use `--jars` at job submit time instead |
| 3 | Shell `echo` inside `gcloud` command causes parse error | Moved echo AFTER gcloud command |
| 4 | `gs://spark-lib/delta/` does not exist | Downloads from Maven Central in `00_setup.sh` |
| 5 | `NoClassDefFoundError: io/delta/storage/LogStore` | Both `delta-core` AND `delta-storage` JARs included |
| 6 | `ModuleNotFoundError: No module named 'delta'` | `--py-files` wheel uploaded and included in Job 3 |
| 7 | `ModuleNotFoundError: No module named 'src'` | All `src.*` dependencies removed — plain Python only |
| 8 | `F.right() has no attribute 'right'` | Replaced with `F.expr("right(col, 10)")` in Window |
| 9 | Silver 0 records — Job 3 not running | Submitted separately with explicit `--async` |
| 10 | Checkpoint conflict on resubmit | `05_resubmit_failed_jobs.sh` clears checkpoint first |
| 11 | `pip download --break-system-packages` invalid | Removed flag — not valid for `pip download` |
| 12 | BQ dataset not found | Dataset created in `00_setup.sh` before tables |
| 13 | Session expired | `gcloud auth login` note added to troubleshooting |
| 14 | BigLake shows duplicates after MERGE | `04_vacuum_delta.sh` removes old pre-MERGE files |

---

## Key Technical Notes

### Why both Delta JARs are needed
```
delta-core_2.12-2.1.0.jar   → Core Delta logic, DeltaDataSource
delta-storage-2.1.0.jar     → LogStore (transaction log on GCS)
                               Without this: NoClassDefFoundError
```

### Why --py-files only for Job 3
```
Job 2 (Landing→Staging): spark.write.format("delta") → JVM only → no wheel
Job 3 (Staging→Silver):  from delta.tables import DeltaTable → needs wheel
```

### Why F.expr() instead of F.right()
```
Databricks adds extra functions to PySpark not in open-source:
  F.right() → Databricks only ❌
  F.expr("right(col, 10)") → Standard SQL → works everywhere ✅
  Note: right() in MERGE condition strings is SQL → always works ✅
```

### BigLake vs Native BQ tables
```
Native BQ: INSERT/UPDATE via BQ SQL ✅ but no auto-refresh ❌
BigLake:   Read-only ❌ but auto-refresh on every query ✅
For this POC: BigLake is correct — analytics only, writes via Spark
```
