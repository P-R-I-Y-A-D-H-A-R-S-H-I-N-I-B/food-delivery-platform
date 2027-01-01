#!/usr/bin/env bash
# Stop every running rider-GPS Dataflow job by DRAINING it (finish in-flight data, stop reading, shut down).
# Unread Pub/Sub messages stay in the subscription (retained 1 day) for the next run.
#   scripts/dataflow_stop.sh            # drain and wait until stopped
#   scripts/dataflow_stop.sh --cancel   # cancel immediately (in-flight windows are lost; use only if drain is stuck)
set -euo pipefail

account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac
REGION="${GCP_REGION:-us-central1}"

# All ACTIVE jobs whose name starts with fd-rider-gps. Matched in the shell (not a gcloud --filter) so a wrong
# filter key can never make a running, billed job invisible. gcloud errors abort the script (set -e + pipefail).
active_gps_jobs() {
  gcloud dataflow jobs list --region "$REGION" --status=active --format="value(name,$1)" \
    | awk -F'\t' '$1 ~ /^fd-rider-gps/ { $1=""; sub(/^\t/, ""); print }' OFS='\t'
}

ACTION="drain"; [ "${1:-}" = "--cancel" ] && ACTION="cancel"

ids="$(active_gps_jobs "id")"
if [ -z "$ids" ]; then
  echo "no rider-gps Dataflow job is running (nothing is billed)"
  exit 0
fi
for id in $ids; do
  echo "==> $ACTION $id"
  gcloud dataflow jobs "$ACTION" "$id" --region "$REGION" --quiet
done

echo "==> waiting for the job(s) to stop (drain can take several minutes)"
for _ in $(seq 1 60); do
  left="$(active_gps_jobs "id,state")"
  [ -z "$left" ] && break
  sleep 20
done
if [ -n "${left:-}" ]; then
  echo "STILL RUNNING after 20 min (billing continues):" >&2; echo "$left" >&2
  echo "If the drain is stuck, run: $0 --cancel" >&2
  exit 1
fi
gcloud dataflow jobs list --region "$REGION" --limit 5 --format="table(id,name,state)"
echo "stopped: no rider-gps job is running"
