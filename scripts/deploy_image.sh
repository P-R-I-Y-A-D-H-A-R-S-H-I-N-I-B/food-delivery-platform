#!/usr/bin/env bash
# Build one component's image with Cloud Build, record it in terraform/images.auto.tfvars, and apply.
# Usage: source ../env.sh && scripts/deploy_image.sh <file-loader|weather|payments-webhook>
#
# images.auto.tfvars (git-ignored) holds ONE line per component. Only this component's line is replaced,
# so deploying one component never removes another (an empty image var would make Terraform destroy it).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
component="${1:-}"
case "$component" in
  file-loader) SRC="ingestion/file_loader"; VAR="file_loader_image"; NAME="file-loader" ;;
  weather)     SRC="ingestion/weather";     VAR="weather_image";     NAME="weather-ingest" ;;
  payments-webhook) SRC="ingestion/payments_webhook"; VAR="payments_webhook_image"; NAME="payments-webhook" ;;
  *) echo "usage: $0 <file-loader|weather|payments-webhook>" >&2; exit 2 ;;
esac

account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac
: "${GCP_PROJECT_ID:?GCP_PROJECT_ID not set; run: source env.sh}"
REGION="${GCP_REGION:-us-central1}"

TAG="$(git -C "$ROOT" rev-parse --short HEAD)-$(date -u +%Y%m%d%H%M%S)"
IMAGE="${REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/fd-containers/${NAME}:${TAG}"

echo "==> building ${IMAGE}"
gcloud builds submit "$ROOT/$SRC" \
  --config "$ROOT/$SRC/cloudbuild.yaml" \
  --substitutions "_IMAGE=${IMAGE}" \
  --service-account "projects/${GCP_PROJECT_ID}/serviceAccounts/fd-cloudbuild@${GCP_PROJECT_ID}.iam.gserviceaccount.com" \
  --gcs-source-staging-dir "gs://fd-build-${GCP_PROJECT_ID}/source" \
  --region "$REGION" --quiet

echo "==> recording ${VAR} in terraform/images.auto.tfvars"
TFVARS="$ROOT/terraform/images.auto.tfvars"
touch "$TFVARS"
tmp="$(mktemp)"
grep -v "^${VAR} *=" "$TFVARS" > "$tmp" || true   # grep exits 1 when no other lines remain; that is fine
printf '%s = "%s"\n' "$VAR" "$IMAGE" >> "$tmp"
mv "$tmp" "$TFVARS"
cat "$TFVARS"

echo "==> deploying with terraform"
cd "$ROOT/terraform"
terraform apply   # shows the plan and asks for "yes"
