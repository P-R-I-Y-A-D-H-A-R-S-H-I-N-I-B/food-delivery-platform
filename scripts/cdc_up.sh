#!/usr/bin/env bash
# Phase 5 on-demand CDC test: create the app database, seed it, start Datastream into BigQuery.
#
#   scripts/cdc_up.sh            # ~15-25 min, BILLED until scripts/cdc_down.sh
#
# Steps: Cloud SQL instance → schema + seed + CDC user + publication + slot (appdb setup) → Datastream stream
# (backfill, then changes) → fd_silver views → policy-tag the raw customer PII (Phase 7) → Dataform "orders" tag
# (hashed fd_silver.customers_scd2 + order gold models). Then run app activity and verify (printed at the end).
# Known gap: between Datastream creating the customers table and step 5 (a few minutes) its PII columns are not
# yet tagged, so project owners could read them raw in that window.
# Safety nets: the plan gate only lets CDC resources change; the COST GUARD alert emails after 3 h up;
# the disk alert catches WAL piling up behind a stalled replication slot.
source "$(dirname "$0")/cdc_lib.sh"

grep -q '^alert_email *= *"[^"]' "$TF/terraform.tfvars" \
  || { echo "ABORT: alert_email is not set in terraform/terraform.tfvars: no CDC without alerts." >&2; exit 1; }
existing="$(fd_instances)"
[ -z "$existing" ] || echo "NOTE: instance already up ($existing): setup re-runs safely, nothing is re-seeded."

cat <<MSG
==> About to create the Phase 5 CDC test stack in $GCP_PROJECT_ID ($REGION):
    Cloud SQL Postgres 16 db-f1-micro (10 GB) + Datastream stream into fd_bronze.
    THIS IS BILLED while it exists. Remove it with: scripts/cdc_down.sh
MSG
read -r -p 'Type "start" to create: ' answer
[ "$answer" = "start" ] || { echo "not started"; exit 1; }

echo "==> 1/6 Cloud SQL instance (5-10 min)"
tf_apply_flags true false
CONN="$(terraform -chdir="$TF" output -json cdc | python -c 'import json,sys; print(json.load(sys.stdin)["connection_name"])')"
echo "    instance: $CONN"

echo "==> 2/6 schema, seed data, CDC user, publication, replication slot"
(cd "$ROOT/cdc" && python -m appdb.cli setup --instance "$CONN")

echo "==> 3/6 Datastream stream (connection profiles are validated against the live database)"
tf_apply_flags true true
STREAM="$(fd_streams)"
for i in $(seq 1 60); do
  state="$(gcloud datastream streams describe "$STREAM" --location="$REGION" --format='value(state)')"
  echo "    stream $STREAM: $state"
  case "$state" in
    RUNNING) break ;;
    FAILED|FAILED_PERMANENTLY) echo "ABORT: stream $state. Errors:" >&2
      gcloud datastream streams describe "$STREAM" --location="$REGION" --format='yaml(errors)' >&2; exit 1 ;;
  esac
  sleep 20
done
[ "$state" = RUNNING ] || { echo "ABORT: stream not RUNNING after 20 min" >&2; exit 1; }

echo "==> 4/6 fd_silver views (waits for Datastream to create the bronze tables; up to 30 min)"
for i in $(seq 1 30); do
  if (cd "$ROOT/cdc" && python -m appdb.cli views 2> "$TF/cdc.views.log"); then break; fi
  echo "    tables not ready yet ($(tail -1 "$TF/cdc.views.log" | cut -c1-140))"; sleep 60
done
grep -q "views created" "$TF/cdc.views.log" || { echo "ABORT: views not created, see terraform/cdc.views.log" >&2; exit 1; }

echo "==> 5/6 policy-tag the raw customer PII columns (contact → SHA-256 for everyone but fd-dataform)"
(cd "$ROOT/cdc" && python -m appdb.cli protect)

echo "==> 6/6 Dataform \"orders\" tag: hashed fd_silver.customers_scd2 + order gold models (runs main from GitHub)"
"$ROOT/scripts/dataform_run.sh" orders

cat <<MSG

==> CDC is running. Next:
    (cd cdc && python -m appdb.cli simulate --instance $CONN --rounds 2)   # app activity
    # wait for Datastream to deliver (data freshness up to 15 min), then rebuild silver customers and verify:
    scripts/dataform_run.sh orders
    (cd cdc && python -m appdb.cli verify --instance $CONN)                # Postgres == BigQuery, row for row
    scripts/cdc_down.sh                                                       # STOP BILLING
MSG
