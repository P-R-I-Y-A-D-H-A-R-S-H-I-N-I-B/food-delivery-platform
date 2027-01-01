#!/usr/bin/env bash
# Start the rider-GPS streaming pipeline.
#
#   scripts/dataflow_start.sh local      # DirectRunner on this laptop: no Dataflow cost (Ctrl-C to stop)
#   scripts/dataflow_start.sh dataflow   # real Dataflow job: BILLED until scripts/dataflow_stop.sh
#
# Dataflow streaming jobs cannot be paused (pause is batch-only), so "off" means: no job running.
# Safety nets: refuses to start a second job; 1 worker max; the job cancels itself after MAX_HOURS
# (Dataflow service option); and the "COST GUARD" alert emails you after 3 hours.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MODE="${1:-}"
MAX_HOURS="${MAX_HOURS:-2}"
case "$MODE" in local|dataflow) ;; *) echo "usage: $0 <local|dataflow>" >&2; exit 2 ;; esac

account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac
: "${GCP_PROJECT_ID:?run: source env.sh}"
P="$GCP_PROJECT_ID"; REGION="${GCP_REGION:-us-central1}"

# All ACTIVE jobs whose name starts with fd-rider-gps. Matched in the shell (not a gcloud --filter) so a wrong
# filter key can never make a running, billed job invisible. gcloud errors abort the script (set -e + pipefail).
active_gps_jobs() {
  gcloud dataflow jobs list --region "$REGION" --status=active --format="value(name,$1)" \
    | awk -F'\t' '$1 ~ /^fd-rider-gps/ { $1=""; sub(/^\t/, ""); print }' OFS='\t'
}

PY="$ROOT/../.venv-beam/bin/python"
[ -x "$PY" ] || { echo "ABORT: $PY missing. Create it: python3.11 -m venv ../.venv-beam && ../.venv-beam/bin/pip install -r pipelines/rider_gps/requirements.txt" >&2; exit 1; }

active="$(active_gps_jobs "id,name")"
if [ -n "$active" ]; then
  echo "ABORT: a rider-gps job is already running (stop it first with scripts/dataflow_stop.sh):" >&2
  echo "$active" >&2
  exit 1
fi

ARGS=(--subscription "projects/$P/subscriptions/fd-rider-gps-dataflow" --bq_project "$P")
cd "$ROOT/pipelines/rider_gps"

if [ "$MODE" = local ]; then
  echo "==> local DirectRunner against the real subscription/tables (uses your personal credentials). Ctrl-C to stop."
  exec "$PY" -m rider_gps.pipeline "${ARGS[@]}" --runner DirectRunner --direct_num_workers 1
fi

JOB="fd-rider-gps-$(date -u +%Y%m%d-%H%M%S)"
cat <<MSG
==> About to start Dataflow job $JOB
    1 worker (n1-standard-2), Streaming Engine, auto-cancels after ${MAX_HOURS}h.
    THIS IS BILLED while it runs. Stop it with: scripts/dataflow_stop.sh
MSG
read -r -p 'Type "start" to launch: ' answer
[ "$answer" = "start" ] || { echo "not started"; exit 1; }

"$PY" -m rider_gps.pipeline "${ARGS[@]}" \
  --runner DataflowRunner --project "$P" --region "$REGION" --job_name "$JOB" \
  --service_account_email "fd-dataflow@${P}.iam.gserviceaccount.com" \
  --temp_location "gs://fd-temp-${P}/dataflow/tmp" --staging_location "gs://fd-temp-${P}/dataflow/staging" \
  --enable_streaming_engine --num_workers 1 --max_num_workers 1 --autoscaling_algorithm NONE \
  --machine_type n1-standard-2 --disk_size_gb 30 \
  --dataflow_service_options "max_workflow_runtime_walltime_seconds=$((MAX_HOURS * 3600))" \
  --labels project=food-delivery-platform --labels pipeline=rider-gps \
  --setup_file ./setup.py

active_gps_jobs "id,name,state"
