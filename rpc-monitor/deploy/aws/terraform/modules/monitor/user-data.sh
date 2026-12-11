#!/bin/bash
set -euo pipefail

# Run this whole script (user-data plus run-monitor.sh) on every boot, like
# GCP's startup-script: each boot downloads the Doppler secrets again, so a
# reboot picks up rotated provider keys. cloud-init runs per-boot scripts before
# user-data, so on first boot the copy doesn't exist yet and this runs once.
PER_BOOT=/var/lib/cloud/scripts/per-boot/rpc-monitor.sh
if [ "$0" != "$PER_BOOT" ]; then
  install -D -m 700 "$0" "$PER_BOOT"
fi

retry() {
  local n=0
  until "$@"; do
    n=$((n + 1))
    [ "$n" -ge 5 ] && return 1
    sleep $((n * 10))
  done
}

retry dnf install -y docker
systemctl enable --now docker

export IMAGE="${monitor_image}"
export REGION="${monitor_region}"
export DOPPLER_TOKEN="${doppler_token}"
export INFRA=aws
export CONF_DIR=/var/lib/rpc-latency-monitor

docker rm -f rpc-monitor alloy >/dev/null 2>&1 || true

rm -rf "$CONF_DIR"
mkdir -p "$CONF_DIR"

echo "${monitor_config_b64}" | base64 -d >"$CONF_DIR/config.yaml"
echo "${alloy_config_b64}" | base64 -d >"$CONF_DIR/config.alloy"

