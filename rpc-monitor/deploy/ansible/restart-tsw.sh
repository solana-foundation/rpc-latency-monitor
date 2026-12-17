#!/usr/bin/env bash
# Restarts systemd services on chosen Teraswitch hosts, for when a provider asks
# us to drop long-lived connections (e.g. it moved an endpoint and our probes
# keep reaching the old servers over keep-alive). Nothing is deployed: the
# runner reads only the tsw inventory and known_hosts and runs `systemctl
# restart` through ansible.
#
#   HOSTS     comma-separated inventory host names and/or monitor regions
#             (e.g. "fra2,ams3"), or "all" for every tsw host
#   SERVICES  comma-separated units: rpc-monitor, grpc-bench, alloy
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${INVENTORY_TSW_B64:?base64 tsw inventory, from Doppler}"
: "${KNOWN_HOSTS_B64:?base64 known_hosts covering the tsw hosts, from Doppler}"
: "${HOSTS:?set HOSTS to host names or regions (comma-separated), or all}"
: "${SERVICES:?set SERVICES to rpc-monitor, grpc-bench and/or alloy (comma-separated)}"

services=()
for s in ${SERVICES//,/ }; do
  case "$s" in
    rpc-monitor|grpc-bench|alloy) services+=("$s") ;;
    *) echo "unknown service: $s (rpc-monitor|grpc-bench|alloy)" >&2; exit 1 ;;
  esac
done

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
INVENTORY="$WORK_DIR/teraswitch.yml"
echo "$INVENTORY_TSW_B64" | base64 -d >"$INVENTORY"
chmod 600 "$INVENTORY"
# ansible.cfg reads known_hosts relative to this directory.
echo "$KNOWN_HOSTS_B64" | base64 -d >"$SCRIPT_DIR/known_hosts"
chmod 600 "$SCRIPT_DIR/known_hosts"

cd "$SCRIPT_DIR"
# Only hosts in the tsw group are eligible, whatever else the inventory holds.
members="$(ansible tsw --inventory "$INVENTORY" --list-hosts 2>/dev/null | tail -n +2 | awk '{print $1}')"
[ -n "$members" ] || { echo "no hosts in the tsw group of INVENTORY_TSW_B64" >&2; exit 1; }
hostvars="$(ansible-inventory --inventory "$INVENTORY" --list | jq -c '._meta.hostvars // {}')"

targets=()
if [ "$HOSTS" = all ]; then
  targets=($members)
else
  missing=0
  for t in ${HOSTS//,/ }; do
    # A target matches a host by inventory name or by its monitor_region.
    matched="$(jq -r --arg t "$t" 'to_entries[] | select(.key == $t or .value.monitor_region == $t) | .key' <<<"$hostvars" \
      | grep -xF -f <(printf '%s\n' "$members") || true)"
    if [ -z "$matched" ]; then
      echo "no tsw host is named or in region '$t'" >&2
      missing=1
      continue
    fi
    targets+=($matched)
  done
  [ "$missing" = 0 ] || {
    echo "tsw hosts (region): $(jq -r 'to_entries[] | "\(.key) (\(.value.monitor_region // "?"))"' <<<"$hostvars" \
      | grep -F -f <(printf '%s\n' "$members") | paste -sd ' ' -)" >&2
    exit 1
  }
fi
limit="$(printf '%s\n' "${targets[@]}" | sort -u | paste -sd ':' -)"

echo "restarting ${services[*]} on: ${limit//:/ }"
for s in "${services[@]}"; do
  ansible "$limit" --inventory "$INVENTORY" --become \
    -m ansible.builtin.systemd -a "name=$s state=restarted"
done
# The units report active as soon as their process starts, so give a crash at
# startup time to show. `systemctl is-active a b` succeeds if any one unit is
# active, so check each unit on its own, print every state, and fail the host
# if any unit is not active.
sleep 10
ansible "$limit" --inventory "$INVENTORY" --become -m ansible.builtin.shell \
  -a "rc=0; for s in ${services[*]}; do st=\$(systemctl is-active \$s) || rc=1; echo \"\$s: \$st\"; done; exit \$rc"
