#!/usr/bin/env bash
# Print the commit the last completed benchmark rollout deployed, or nothing
# when that is unknown.
#
# The deploy gate diffs against this commit rather than the push's parent: a
# newer run replaces a pending one in the concurrency group, so a push's own
# diff can miss changes from the run it replaced. Diffing against what last
# reached the hosts covers every change that has not.
#
# Walks this workflow's completed runs on main, newest first, and stops at the
# first whose "Deploy gRPC benchmark (metal)" step succeeded. That run's commit
# is printed only for push runs: a manual dispatch may have deployed any `ref`,
# so after one nothing is printed and the gate deploys. Runs that skipped the
# step are passed over; failed or cancelled ones too, so the result is an older
# commit and the gate errs towards deploying.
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

runs="$(api "actions/workflows/$WORKFLOW/runs?branch=main&status=completed&per_page=50" \
  | jq -r --argjson self "$GITHUB_RUN_ID" \
      '.workflow_runs[] | select(.id != $self) | "\(.id) \(.event) \(.head_sha)"')"

while read -r id event sha; do
  [ -n "$id" ] || continue
  step="$(api "actions/runs/$id/jobs" \
    | jq -r --arg step "$STEP" '[.jobs[].steps[]? | select(.name == $step) | .conclusion] | first // ""')"
  if [ "$step" = success ]; then
    if [ "$event" = push ]; then echo "$sha"; fi
    exit 0
  fi
done <<<"$runs"
