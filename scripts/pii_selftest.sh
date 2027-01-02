#!/usr/bin/env bash
# Phase 7: prove PII masking end to end with the real policy tags and data policies.
#
#   scripts/pii_selftest.sh
#
# Creates a throwaway table fd_governance.pii_selftest_<ts> whose columns carry the two policy tags, INSERTs known
# values (inserts need no Fine-Grained Reader), reads them back as the current account and checks:
#   contact          → SHA-256 of the raw value (predefined SHA256 rule), never the raw value
#   precise_location → cut to 2 decimals (custom routine fd_governance.mask_coordinate)
# The table is dropped on exit, pass or fail. Exit 1 on any mismatch.
set -Eeuo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; TF="$ROOT/terraform"
account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in *@gmail.com) ;; *) echo "ABORT: gcloud account '$account' is not the personal one. Run: source env.sh" >&2; exit 1 ;; esac
: "${GCP_PROJECT_ID:?run: source env.sh}"

tags="$(terraform -chdir="$TF" output -json pii_policy_tags)"
contact="$(python -c 'import json,sys; print(json.loads(sys.argv[1])["contact"])' "$tags")"
location="$(python -c 'import json,sys; print(json.loads(sys.argv[1])["precise_location"])' "$tags")"

T="fd_governance.pii_selftest_$(date +%s)"
trap 'bq rm -f -t "$T" >/dev/null 2>&1 && echo "    dropped $T"' EXIT
schema="$(mktemp)"
cat > "$schema" <<JSON
[{"name":"id","type":"INT64","mode":"REQUIRED"},
 {"name":"email","type":"STRING","policyTags":{"names":["$contact"]}},
 {"name":"lat","type":"FLOAT64","policyTags":{"names":["$location"]}}]
JSON
bq mk --table --expiration 3600 "$T" "$schema" >/dev/null
echo "==> created $T (expires in 1 h even if this script is killed)"
bq query --use_legacy_sql=false --label=service:fd-pii-selftest --format=none \
  "INSERT INTO \`$T\` VALUES (1, 'customer1@example.com', 12.971598), (2, 'x@y.in', -33.8688)"

got="$(bq query --use_legacy_sql=false --label=service:fd-pii-selftest --format=json \
  "SELECT id, email, lat FROM \`$T\` ORDER BY id")"
python - "$got" <<'PY'
import base64, hashlib, json, sys
rows = {int(r["id"]): r for r in json.loads(sys.argv[1])}
want = {1: ("customer1@example.com", 12.97), 2: ("x@y.in", -33.86)}
ok = True
for i, (raw_email, lat) in want.items():
    r = rows[i]
    digest = hashlib.sha256(raw_email.encode()).digest()
    sha_hex, sha_b64 = digest.hex(), base64.b64encode(digest).decode()   # accept either encoding of the hash
    email_ok = r["email"] != raw_email and r["email"] in (sha_hex, sha_b64)
    lat_ok = float(r["lat"]) == lat
    print(f"    row {i}: email {'masked (SHA-256)' if email_ok else 'NOT MASKED: ' + r['email']}"
          f" | lat {r['lat']} {'(cut to 2 dp)' if lat_ok else '!= expected ' + str(lat)}")
    ok &= email_ok and lat_ok
print("==> PASS: masked readers never see raw PII" if ok else "==> FAIL")
sys.exit(0 if ok else 1)
PY
