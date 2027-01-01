#!/usr/bin/env bash
# Add a random signing secret to Secret Manager for the payments webhook.
# The value is generated here and piped straight into Secret Manager: it is never printed,
# never written to disk, and never stored in Terraform state.
#
# Usage: source ../env.sh && scripts/create_webhook_secret.sh           # only if no version exists yet
#        source ../env.sh && scripts/create_webhook_secret.sh --rotate  # add a new version
# Rotation without downtime: WEBHOOK_SECRETS accepts several comma-separated secrets, see webhook_app/signature.py.
set -euo pipefail

SECRET="fd-payments-webhook-secret"
account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac

existing="$(gcloud secrets versions list "$SECRET" --filter="state=ENABLED" --format="value(name)" | wc -l | tr -d ' ')"
if [ "$existing" != "0" ] && [ "${1:-}" != "--rotate" ]; then
  echo "secret $SECRET already has $existing enabled version(s); use --rotate to add a new one"
  exit 0
fi
openssl rand -hex 32 | tr -d '\n' | gcloud secrets versions add "$SECRET" --data-file=- --format="value(name)"
echo "added a new version to $SECRET"
