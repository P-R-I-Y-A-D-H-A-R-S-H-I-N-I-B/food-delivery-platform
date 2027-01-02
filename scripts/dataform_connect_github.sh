#!/usr/bin/env bash
# Connect the Dataform repository to GitHub and turn on the daily schedule (Phase 6). Run once, and again
# whenever the token expires (the STALE alert will tell you).
#
#   scripts/dataform_connect_github.sh
#
# Token (Dataform docs, "Connect to a third-party Git repository"): GitHub → Settings → Developer settings →
# Fine-grained tokens → Generate. Repository access: ONLY this repository. Permissions → Contents: Read and write.
# Expiration: your choice (e.g. 90 days). The token is read without echo, checked against the GitHub API,
# and piped to Secret Manager on stdin: it never appears on a command line, in Terraform state or in git.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; TF="$ROOT/terraform"
account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in *@gmail.com) ;; *) echo "ABORT: gcloud account '$account' is not the personal one. Run: source env.sh" >&2; exit 1 ;; esac
: "${GCP_PROJECT_ID:?run: source env.sh}"
export GH_REPO_PATH="P-R-I-Y-A-D-H-A-R-S-H-I-N-I-B/food-delivery-platform"

read -r -s -p "Paste the fine-grained GitHub token (input hidden): " TOKEN; echo
case "$TOKEN" in github_pat_*) ;; *) echo "ABORT: expected a fine-grained token (starts with github_pat_)" >&2; exit 1 ;; esac

code="$(printf 'Authorization: Bearer %s\n' "$TOKEN" \
  | curl -s -o /dev/null -w '%{http_code}' -H @- "https://api.github.com/repos/$GH_REPO_PATH/contents/workflow_settings.yaml")"
[ "$code" = 200 ] || { echo "ABORT: token cannot read $GH_REPO_PATH (HTTP $code). Check repository access + Contents permission." >&2; exit 1; }
echo "    token can read $GH_REPO_PATH"

printf '%s' "$TOKEN" | gcloud secrets versions add fd-dataform-github-token --data-file=- --format='value(name)' \
  | sed 's/^/    stored secret version: /'
unset TOKEN

echo "==> enabling the Dataform repository + daily schedule"
echo 'dataform_enabled = true' > "$TF/dataform.auto.tfvars"
terraform -chdir="$TF" plan -input=false -out=dataform.tfplan -no-color > /dev/null
terraform -chdir="$TF" show -json dataform.tfplan | python "$ROOT/scripts/tf_gate.py" \
  '^(google_dataform_repository(_release_config|_workflow_config)?\.|google_monitoring_alert_policy\.dataform_stale\[)'
terraform -chdir="$TF" apply -input=false -no-color dataform.tfplan | grep -E "Apply complete"
terraform -chdir="$TF" plan -input=false -detailed-exitcode -no-color > /dev/null \
  || { echo "ABORT: state does not match after apply (run terraform plan)" >&2; exit 1; }
echo "==> connected. First run now: scripts/dataform_run.sh"
