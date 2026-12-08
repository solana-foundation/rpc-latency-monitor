#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROVIDER="${PROVIDER:-${1:-all}}"
TARGET="${TARGET:-all}"
if [ "$TARGET" = "alerts" ] || [ "$TARGET" = "rawapi" ]; then
  PROVIDER=gcp
fi

run_gcp() {
  : "${PROJECT:?}" "${GCP_TF_STATE_BUCKET:?}"
  TF_STATE_BUCKET="$GCP_TF_STATE_BUCKET" REGION="${REGION:-us-east4}" \
    TARGET="${TARGET:-all}" IMAGE_SHA="${IMAGE_SHA:-}" PROJECT="$PROJECT" \
    "$ROOT/gcp/deploy.sh"
}

run_aws() {
  : "${AWS_TF_STATE_BUCKET:?}"
  TF_STATE_BUCKET="$AWS_TF_STATE_BUCKET" STATE_REGION="${STATE_REGION:-us-east-1}" \
    IMAGE_SHA="${IMAGE_SHA:-}" "$ROOT/aws/deploy.sh"
}

run_metal() {
  local group="$1"
  if ! compgen -G "$HOME/.ssh/id_*" >/dev/null 2>&1; then
    echo "warning: no SSH key at ~/.ssh/id_* on this runner — bare-metal (${group}) SSH auth will fail" >&2
  fi
  LIMIT="$group" IMAGE_SHA="${IMAGE_SHA:-}" "$ROOT/ansible/deploy.sh"
}

case "$PROVIDER" in
  gcp)      run_gcp ;;
  aws)      run_aws ;;
  latitude) echo "latitude is decommissioned (hosts treated as compromised, 2026-12-08)" >&2; exit 1 ;;
  tsw)      run_metal tsw ;;
  all)      run_gcp; run_aws; run_metal tsw ;;
  *) echo "unknown provider: $PROVIDER (all|gcp|aws|tsw)" >&2; exit 1 ;;
esac

echo "deploy complete (provider=$PROVIDER)"
