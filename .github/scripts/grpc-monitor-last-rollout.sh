#!/usr/bin/env bash
# Print the commit the last completed benchmark rollout deployed, or nothing
# when that is unknown.
#
# The deploy gate diffs against this commit rather than the push's parent: a
# newer run replaces a pending one in the concurrency group, so a push's own
# diff can miss changes from the run it replaced. Diffing against what last
# reached the hosts covers every change that has not.
#
# Walks this workflow's completed runs on every branch (a manual dispatch can
# start from any branch and deploy any `ref`), newest first, and stops at the
# first that ran the "Deploy gRPC benchmark (metal)" step:
# - succeeded on a push: prints that run's commit.
# - succeeded on a manual dispatch: prints nothing, since it may have deployed
#   any `ref`.
# - failed or was cancelled: prints nothing, since it may have updated some
#   hosts before stopping, so what they run is unknown.
# Runs that never reached the step (gate said no, or cancelled while queued)
# left the hosts alone and are passed over. Printing nothing makes the gate
# deploy.
#
# Needs GITHUB_TOKEN with actions:read, plus the GITHUB_* variables Actions sets.
set -euo pipefail

WORKFLOW="deploy-grpc-monitor.yml"
STEP="Deploy gRPC benchmark (metal)"

api() {
  curl -fsSL --retry 3 \
    -H "Authorization: Bearer $GITHUB_TOKEN" \
    -H "Accept: application/vnd.github+json" \
    "$GITHUB_API_URL/repos/$GITHUB_REPOSITORY/$1"
}

runs="$(api "actions/workflows/$WORKFLOW/runs?status=completed&per_page=50" \
  | jq -r --argjson self "$GITHUB_RUN_ID" \
      '.workflow_runs[] | select(.id != $self) | "\(.id) \(.event) \(.head_sha)"')"

while read -r id event sha; do
  [ -n "$id" ] || continue
  step="$(api "actions/runs/$id/jobs" \
    | jq -r --arg step "$STEP" '[.jobs[].steps[]? | select(.name == $step) | .conclusion] | first // ""')"
  case "$step" in
    success)
      if [ "$event" = push ]; then echo "$sha"; fi
      exit 0 ;;
    failure|cancelled) exit 0 ;;
  esac
done <<<"$runs"
