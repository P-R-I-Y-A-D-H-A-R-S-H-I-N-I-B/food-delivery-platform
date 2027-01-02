#!/usr/bin/env bash
# Run the Dataform workflow in GCP now (same code, service account and tags as the daily schedule).
#
#   scripts/dataform_run.sh            # tags: daily
#   scripts/dataform_run.sh daily orders
#
# Compiles the current main branch through the release config, starts a workflow invocation, waits, and exits
# non-zero (listing the failed actions) unless every action succeeded.
set -Eeuo pipefail
account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in *@gmail.com) ;; *) echo "ABORT: gcloud account '$account' is not the personal one. Run: source env.sh" >&2; exit 1 ;; esac
: "${GCP_PROJECT_ID:?run: source env.sh}"
REGION="${GCP_REGION:-us-central1}"
REPO="projects/$GCP_PROJECT_ID/locations/$REGION/repositories/fd-food-delivery"
API="https://dataform.googleapis.com/v1"
SA="fd-dataform@$GCP_PROJECT_ID.iam.gserviceaccount.com"
if [ $# -eq 0 ]; then TAGS=(daily); else TAGS=("$@"); fi

api() {  # api METHOD PATH [JSON]: the access token goes in a header read from stdin, not argv
  local m="$1" p="$2" body="${3:-}"
  printf 'Authorization: Bearer %s\n' "$(gcloud auth print-access-token)" \
    | curl -sS --fail-with-body -X "$m" -H @- -H 'Content-Type: application/json' \
        ${body:+--data "$body"} "$API/$p"
}
field() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

echo "==> compiling main (release config main-daily)"
comp="$(api POST "$REPO/compilationResults" "{\"releaseConfig\": \"$REPO/releaseConfigs/main-daily\"}")"
errors="$(printf '%s' "$comp" | field '.get("compilationErrors", [])')"
[ "$errors" = "[]" ] || { echo "ABORT: compilation errors: $errors" >&2; exit 1; }
cname="$(printf '%s' "$comp" | field '["name"]')"
echo "    $(printf '%s' "$comp" | field '.get("resolvedGitCommitSha", "?")') → $cname"

tags_json="$(printf '%s\n' "${TAGS[@]}" | python3 -c 'import json,sys; print(json.dumps([l.strip() for l in sys.stdin if l.strip()]))')"
inv="$(api POST "$REPO/workflowInvocations" \
  "{\"compilationResult\": \"$cname\", \"invocationConfig\": {\"includedTags\": $tags_json, \"serviceAccount\": \"$SA\"}}")"
iname="$(printf '%s' "$inv" | field '["name"]')"
echo "==> started $iname (tags $tags_json)"

for _ in $(seq 1 120); do
  state="$(api GET "$iname" | field '["state"]')"
  case "$state" in RUNNING|CANCELING|STATE_UNSPECIFIED) sleep 10 ;; *) break ;; esac
done
echo "    final state: $state"
api GET "$iname:query" | python3 -c '
import json, sys
for a in json.load(sys.stdin).get("workflowInvocationActions", []):
    t, reason = a["target"], a.get("failureReason", "")
    print("    %10s  %s.%s%s" % (a.get("state", "?"), t["schema"], t["name"], ("  <- " + reason[:200]) if reason else ""))
'
[ "$state" = SUCCEEDED ] || { echo "FAILED: Dataform run ended $state" >&2; exit 1; }
