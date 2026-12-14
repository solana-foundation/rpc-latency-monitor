#!/usr/bin/env bash
# Runs decommission-latitude.yml against the Latitude hosts. Kept apart from
# deploy.sh so the Latitude inventory never lands in inventory/, where a normal
# deploy could pick it up: it goes to a temp file that is removed on exit.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${INVENTORY_LATITUDE_B64:?base64 Latitude inventory, from Doppler}"
: "${KNOWN_HOSTS_B64:?base64 known_hosts covering the Latitude hosts, from Doppler}"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
echo "$INVENTORY_LATITUDE_B64" | base64 -d >"$WORK_DIR/latitude.yml"
chmod 600 "$WORK_DIR/latitude.yml"
# ansible.cfg reads known_hosts relative to this directory.
echo "$KNOWN_HOSTS_B64" | base64 -d >"$SCRIPT_DIR/known_hosts"
chmod 600 "$SCRIPT_DIR/known_hosts"

cd "$SCRIPT_DIR"
ansible-playbook decommission-latitude.yml \
  --inventory "$WORK_DIR/latitude.yml" \
  ${CHECK:+--check}
