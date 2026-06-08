#!/bin/bash
# =============================================================================
# 06_shutdown.sh — Stop all jobs and cluster to save cost
# =============================================================================
PROJECT="poc-for-gcp-497606"
REGION="us-central1"
CLUSTER="elc-cdp-cluster"

echo "=== Killing all active jobs ==="
for job in $(gcloud dataproc jobs list \
  --cluster=${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT} \
  --state-filter=active \
  --format="value(reference.jobId)" 2>/dev/null); do
  gcloud dataproc jobs kill ${job} \
    --region=${REGION} \
    --project=${PROJECT} --quiet
  echo "  ✅ Killed: ${job}"
done

echo ""
echo "=== Stopping Dataproc cluster ==="
gcloud dataproc clusters stop ${CLUSTER} \
  --region=${REGION} \
  --project=${PROJECT}

echo ""
echo "✅ All stopped"
echo "Cost from now: ~\$0.01/day (GCS storage only)"
