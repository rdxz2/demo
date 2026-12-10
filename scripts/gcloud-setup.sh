#!/usr/bin/env bash
# One-time setup of the gcloud CLI and Application Default Credentials (ADC) for this repo only.
#
# Everything is stored in .config/gcloud inside this repo (gitignored, dockerignored), so this folder
# signs in with your personal Google account (richard.dharmawan@gmail.com) while the rest of the
# machine keeps its own config (~/.config/gcloud).
# No service account key anywhere: cdc and airflow read the ADC file written here via CLOUDSDK_CONFIG.
#
# Usage: scripts/gcloud-setup.sh [project-id]
# Re-run it to switch account or refresh expired credentials.
set -euo pipefail

PROJECT_ID="${1:-xz12321}"
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
export CLOUDSDK_CONFIG="$REPO_DIR/.config/gcloud"

# Credentials live here: readable by you only
mkdir -p "$CLOUDSDK_CONFIG"
chmod 700 "$REPO_DIR/.config" "$CLOUDSDK_CONFIG"

echo "gcloud config folder: $CLOUDSDK_CONFIG"
echo "Pick your PERSONAL Google account (richard.dharmawan@gmail.com) in both browser sign-ins."

# 1. gcloud CLI credentials
gcloud auth login
gcloud config set project "$PROJECT_ID"

# 2. ADC for local services (BigQuery, GCS).
#    Note: Google blocks the default gcloud OAuth client from Workspace scopes (Sheets/Drive) on
#    personal Gmail accounts; for gsheet_to_bq locally, use --impersonate-service-account instead.
gcloud auth application-default login
gcloud auth application-default set-quota-project "$PROJECT_ID"

# 3. Check
gcloud auth list
gcloud auth application-default print-access-token > /dev/null
echo "ADC OK: $CLOUDSDK_CONFIG/application_default_credentials.json"
