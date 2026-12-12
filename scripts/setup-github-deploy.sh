#!/usr/bin/env bash
# One-time setup, run in Google Cloud Shell: lets GitHub Actions deploy this repo to Cloud Run
# without any stored key (Workload Identity Federation). Safe to re-run.
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-project-71fb348c-fc47-4d4c-98c}"
REPO="${REPO:-wasimakrammind/project-real-time_streaming-video-analytics}"
SA_NAME=github-deployer
POOL=github
PROVIDER=repo

PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
SA="$SA_NAME@$PROJECT_ID.iam.gserviceaccount.com"
gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable iamcredentials.googleapis.com sts.googleapis.com run.googleapis.com \
  cloudbuild.googleapis.com artifactregistry.googleapis.com >/dev/null

echo "== Service account that GitHub Actions will act as"
gcloud iam service-accounts describe "$SA" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "$SA_NAME" --display-name="GitHub Actions deployer"

grant() { gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA" \
  --role="$1" --condition=None --quiet >/dev/null && echo "  granted $1"; }
# Deploying from source: upload source, start a Cloud Build, update the Cloud Run service.
if ! grant roles/run.sourceDeveloper 2>/dev/null; then
  for role in roles/run.developer roles/cloudbuild.builds.editor roles/storage.admin roles/artifactregistry.writer; do grant "$role"; done
fi
grant roles/iam.serviceAccountUser            # act as the build/runtime service account
grant roles/serviceusage.serviceUsageConsumer
grant roles/logging.viewer                    # stream build logs into the Actions run

echo "== Workload identity pool and GitHub OIDC provider (only $REPO may use it)"
gcloud iam workload-identity-pools describe "$POOL" --location=global >/dev/null 2>&1 || \
  gcloud iam workload-identity-pools create "$POOL" --location=global --display-name="GitHub Actions"
gcloud iam workload-identity-pools providers describe "$PROVIDER" --location=global \
  --workload-identity-pool="$POOL" >/dev/null 2>&1 || \
  gcloud iam workload-identity-pools providers create-oidc "$PROVIDER" --location=global \
    --workload-identity-pool="$POOL" --display-name="GitHub repo" \
    --issuer-uri="https://token.actions.githubusercontent.com" \
    --attribute-mapping="google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.ref=assertion.ref" \
    --attribute-condition="assertion.repository=='$REPO' && assertion.ref=='refs/heads/main'"

gcloud iam service-accounts add-iam-policy-binding "$SA" --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/projects/$PROJECT_NUMBER/locations/global/workloadIdentityPools/$POOL/attribute.repository/$REPO" \
  --quiet >/dev/null

echo
echo "Done. GitHub Actions (main branch of $REPO only) can now deploy to Cloud Run in $PROJECT_ID."
echo "workload_identity_provider: projects/$PROJECT_NUMBER/locations/global/workloadIdentityPools/$POOL/providers/$PROVIDER"
echo "service_account:            $SA"
