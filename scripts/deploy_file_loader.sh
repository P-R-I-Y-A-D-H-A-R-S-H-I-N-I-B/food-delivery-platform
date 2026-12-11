#!/usr/bin/env bash
# Build the file-loader image with Cloud Build and deploy it with Terraform.
# Usage: source ../env.sh && scripts/deploy_file_loader.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

account="$(gcloud config get-value account 2>/dev/null)"
case "$account" in
  *@gmail.com) ;;
  *) echo "ABORT: active gcloud account is '$account', not the personal account. Run: source env.sh" >&2; exit 1 ;;
esac
: "${GCP_PROJECT_ID:?GCP_PROJECT_ID not set; run: source env.sh}"
REGION="${GCP_REGION:-us-central1}"

TAG="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo manual)-$(date -u +%Y%m%d%H%M%S)"
IMAGE="${REGION}-docker.pkg.dev/${GCP_PROJECT_ID}/fd-containers/file-loader:${TAG}"

echo "==> building ${IMAGE}"
gcloud builds submit "$ROOT/ingestion/file_loader" \
  --config "$ROOT/ingestion/file_loader/cloudbuild.yaml" \
  --substitutions "_IMAGE=${IMAGE}" \
  --service-account "projects/${GCP_PROJECT_ID}/serviceAccounts/fd-cloudbuild@${GCP_PROJECT_ID}.iam.gserviceaccount.com" \
  --gcs-source-staging-dir "gs://fd-build-${GCP_PROJECT_ID}/source" \
  --region "$REGION" --quiet

echo "==> deploying with terraform"
cd "$ROOT/terraform"
# Persist the deployed image (git-ignored *.auto.tfvars) so a later plain `terraform apply` keeps it.
printf 'file_loader_image = "%s"\n' "$IMAGE" > images.auto.tfvars
terraform apply   # shows the plan and asks for "yes"
