#!/usr/bin/env bash
# Tear down the Phase 5 CDC test: stream first (stops reading the slot), then the instance (the slot and WAL
# go with it), then the password versions. The BigQuery tables Datastream wrote are KEPT (history).
#
#   scripts/cdc_down.sh
source "$(dirname "$0")/cdc_lib.sh"

read -r -p 'Type "delete" to remove the CDC stream, the Cloud SQL instance and its data: ' answer
[ "$answer" = "delete" ] || { echo "nothing deleted"; exit 1; }

echo "==> 1/3 stop + delete the Datastream stream and connection profiles"
streams="$(fd_streams)"
if [ -n "$streams" ]; then
  tf_apply_flags true false   # instance kept for this step: the stream is removed while its source still exists
else
  echo "    no fd stream present"
fi
echo "==> 2/3 delete the Cloud SQL instance"
tf_apply_flags false false

echo "==> 3/3 destroy password versions (new ones are generated on the next cdc_up)"
for s in fd-cdc-postgres-password fd-cdc-datastream-password; do
  versions="$(gcloud secrets versions list "$s" --filter="state:ENABLED OR state:DISABLED" --format="value(name)")"
  for v in $versions; do
    gcloud secrets versions destroy "$v" --secret="$s" --quiet > /dev/null
    echo "    destroyed $s version $v"
  done
done

# Verified from the live APIs, not assumed from the apply:
left_i="$(fd_instances)"; left_s="$(fd_streams)"
if [ -n "$left_i$left_s" ]; then
  echo "ABORT: still present (billed): instances=[$left_i] streams=[$left_s]" >&2; exit 1
fi
echo "==> verified: 0 fd Cloud SQL instances, 0 fd Datastream streams. Nothing CDC-related is billed."
