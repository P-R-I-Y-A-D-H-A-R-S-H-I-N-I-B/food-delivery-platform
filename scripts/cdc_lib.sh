# Shared by cdc_up.sh / cdc_down.sh (sourced, not run).
set -Eeuo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF="$ROOT/terraform"
REGION="${GCP_REGION:-us-central1}"

account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac
: "${GCP_PROJECT_ID:?run: source env.sh}"

# Only these resources may change when the CDC flags flip. Anything else in the plan (drift in another phase,
# an accidental destroy) aborts instead of being applied along the way.
CDC_ADDR_RE='^(google_sql_database_instance\.app|google_sql_database\.app|random_id\.cdc_instance|google_datastream_(connection_profile|stream)\.(appdb|bigquery))\['

# tf_apply_flags <cdc_enabled> <cdc_stream_enabled>
tf_apply_flags() {
  printf 'cdc_enabled        = %s\ncdc_stream_enabled = %s\n' "$1" "$2" > "$TF/cdc.auto.tfvars"
  terraform -chdir="$TF" plan -input=false -out=cdc.tfplan -no-color > "$TF/cdc.plan.log"
  terraform -chdir="$TF" show -json cdc.tfplan | python -c '
import json, re, sys
allowed = re.compile(sys.argv[1])
changes = [(r["address"], r["change"]["actions"]) for r in json.load(sys.stdin).get("resource_changes", [])
           if r["change"]["actions"] not in (["no-op"], ["read"])]
bad = [c for c in changes if not allowed.match(c[0])]
for addr, act in changes:
    print(f"    {\"/\".join(act):>15}  {addr}")
if bad:
    sys.exit(f"ABORT: plan touches non-CDC resources: {bad}. Fix the drift first (terraform plan).")
' "$CDC_ADDR_RE"
  if ! terraform -chdir="$TF" apply -input=false -no-color cdc.tfplan > "$TF/cdc.apply.log" 2>&1; then
    tail -30 "$TF/cdc.apply.log" >&2; echo "ABORT: terraform apply failed (full log: terraform/cdc.apply.log)" >&2; exit 1
  fi
  grep "Apply complete" "$TF/cdc.apply.log"
  # ...and the result is checked against state, not only the exit code:
  terraform -chdir="$TF" plan -input=false -detailed-exitcode -no-color > /dev/null \
    || { echo "ABORT: terraform state does not match the CDC flags after apply (see terraform plan)" >&2; exit 1; }
}

trap 'echo "FAILED at line $LINENO. Anything already created is still BILLED: check with gcloud sql instances list, or run scripts/cdc_down.sh" >&2' ERR

fd_instances() {
  gcloud sql instances list --format="value(name)" | awk '/^fd-appdb-/'
}
fd_streams() {
  gcloud datastream streams list --location="$REGION" --format="value(name)" | awk -F/ '$NF ~ /^fd-appdb-/ {print $NF}'
}
