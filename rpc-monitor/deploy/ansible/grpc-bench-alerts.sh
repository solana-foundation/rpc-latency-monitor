#!/usr/bin/env bash
# Push the gRPC benchmark's alert rules (grpc-monitor/grafana/alerts.ts,
# generated into solana-streaming-alerts.json) to the benchmark's Grafana
# folder, and check the notification route that sends that folder's alerts to
# Slack (grpc-monitor/grafana/alerts-route.json).
#
#   grpc-bench-alerts.sh [ref]   # files from that commit; default: this checkout
#
# deploy.sh runs this after publishing the dashboards. The policy tree is shared
# with every other team on the stack, so a deploy only verifies the route. Add
# or change it by hand, once:
#
#   GRAFANA_APPLY_POLICY_ROUTE=1 doppler run -- rpc-monitor/deploy/ansible/grpc-bench-alerts.sh
set -euo pipefail

REPO_ROOT="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
REF="${1:-}"
: "${GRAFANA_API_URL:?set via Doppler}"
: "${GRAFANA_API_TOKEN:?set via Doppler}"
# Always the folder alerts-route.json matches (deploy.sh creates it with its uid
# as the title), so the rules cannot land somewhere the route does not reach.
FOLDER_UID="grpc-latency"
# Missing only when deploy.sh published the dashboards to another folder.
code="$(curl -sS -o /dev/null -w '%{http_code}' "$GRAFANA_API_URL/api/folders/$FOLDER_UID" \
  -H "Authorization: Bearer $GRAFANA_API_TOKEN")"
case "$code" in
  200) ;;
  404) echo "warn: Grafana folder $FOLDER_UID does not exist — alert rules not published"; exit 0 ;;
  *) echo "error: reading Grafana folder $FOLDER_UID returned HTTP $code" >&2; exit 1 ;;
esac

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
for name in solana-streaming-alerts alerts-route; do
  path="grpc-monitor/grafana/${name}.json"
  if [ -z "$REF" ]; then
    cp "$REPO_ROOT/$path" "$WORK/$name.json"
  elif git -C "$REPO_ROOT" cat-file -e "${REF}:${path}" 2>/dev/null; then
    git -C "$REPO_ROOT" show "${REF}:${path}" >"$WORK/$name.json"
  else
    # A rollback to a commit from before the rules existed leaves them as they are.
    echo "note: ${REF:0:7} has no ${path} — alert rules left unchanged"
    exit 0
  fi
done
rules="$WORK/solana-streaming-alerts.json" route="$WORK/alerts-route.json"

group="$(jq -r .title "$rules")"
body="$(curl -sS -w '\n%{http_code}' -X PUT \
  "$GRAFANA_API_URL/api/v1/provisioning/folder/$FOLDER_UID/rule-groups/$group" \
  -H "Authorization: Bearer $GRAFANA_API_TOKEN" -H "Content-Type: application/json" \
  -H "X-Disable-Provenance: true" --data-binary "@$rules")"
code="${body##*$'\n'}"; body="${body%$'\n'*}"
[ "$code" -ge 200 ] && [ "$code" -lt 300 ] || { echo "alert upsert failed (HTTP $code): $body" >&2; exit 1; }
echo "pushed alert group $group (${REF:+@ ${REF:0:7} }-> folder $FOLDER_UID)"

# Same route handling as push_alerts in ../gcp/deploy.sh.
tree="$(curl -sS -f "$GRAFANA_API_URL/api/v1/provisioning/policies" -H "Authorization: Bearer $GRAFANA_API_TOKEN")"
live="$(jq -c --slurpfile ours "$route" '[.routes[]? | select(.object_matchers == $ours[0].object_matchers)] | first' <<<"$tree")"
if [ "${GRAFANA_APPLY_POLICY_ROUTE:-}" != "1" ]; then
  [ "$(jq -cS 'del(.provenance)' <<<"$live")" = "$(jq -cS . "$route")" ] || {
    echo "notification route on $GRAFANA_API_URL differs from grpc-monitor/grafana/alerts-route.json; the tree is shared, so run $(basename "$0") with GRAFANA_APPLY_POLICY_ROUTE=1 by hand" >&2
    exit 1
  }
  echo "notification route in sync"
  exit 0
fi
ns="$(curl -sS -f "$GRAFANA_API_URL/api/frontend/settings" -H "Authorization: Bearer $GRAFANA_API_TOKEN" | jq -r .namespace)"
rt_url="$GRAFANA_API_URL/apis/notifications.alerting.grafana.app/v0alpha1/namespaces/$ns/routingtrees/user-defined"
merged="$(curl -sS -f "$rt_url" -H "Authorization: Bearer $GRAFANA_API_TOKEN" | jq --slurpfile ours "$route" '
  ($ours[0] | del(.object_matchers) + {matchers: [$ours[0].object_matchers[] | {label: .[0], type: .[1], value: .[2]}]}) as $r
  | .spec.routes = [$r] + [(.spec.routes // [])[] | select(.matchers != $r.matchers)]')"
body="$(curl -sS -w '\n%{http_code}' -X PUT "$rt_url" \
  -H "Authorization: Bearer $GRAFANA_API_TOKEN" -H "Content-Type: application/json" -d "$merged")"
code="${body##*$'\n'}"; body="${body%$'\n'*}"
[ "$code" = "409" ] && { echo "policy tree changed since it was read; rerun to merge onto the latest version" >&2; exit 1; }
[ "$code" -ge 200 ] && [ "$code" -lt 300 ] || { echo "policy route merge failed (HTTP $code): $body" >&2; exit 1; }
echo "merged notification route"
