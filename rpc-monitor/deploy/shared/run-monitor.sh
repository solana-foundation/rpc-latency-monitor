# Download everything before touching the running containers. If the image pull
# or the Doppler download fails, exit and leave the current containers (and the
# config they mount) alone. They keep running, or restart from --restart always
# on boot, until the next boot or deploy retries the download.
# The cloud script has written the new config to $CONF_STAGING.
ENV_FILE=/run/rpc-latency-monitor.env
ENV_TMP="$(mktemp "$ENV_FILE.XXXXXX")"
trap 'rm -f "$ENV_TMP"' EXIT

fetch_env() {
  docker run --rm -e DOPPLER_TOKEN="$DOPPLER_TOKEN" \
    dopplerhq/cli:3@sha256:9f5f13bccb6856ca9a9807bddd5738e4edefb7c307ecbe515087f3e1f11ff4cd \
    secrets download --no-file --format docker >"$ENV_TMP"
}

if ! retry docker pull "$IMAGE"; then
  echo "rpc-monitor: image pull failed; leaving the running containers in place" >&2
  exit 1
fi
if ! retry fetch_env; then
  echo "rpc-monitor: Doppler download failed; leaving the running containers in place" >&2
  exit 1
fi

# Both downloads succeeded: replace the containers. Remove them before swapping
# the config dir, since they bind-mount it.
docker rm -f rpc-monitor alloy >/dev/null 2>&1 || true
rm -rf "$CONF_DIR"
mv "$CONF_STAGING" "$CONF_DIR"
chmod 600 "$ENV_TMP"
mv "$ENV_TMP" "$ENV_FILE"

docker run -d --name rpc-monitor --network host --restart always \
  --memory 2g --memory-swap 2g \
  -e MONITOR_REGION="$REGION" -e MONITOR_INFRA="$INFRA" -e RUST_LOG=info \
  --env-file "$ENV_FILE" \
  -v "$CONF_DIR":/conf:ro \
  "$IMAGE" --config /conf/config.yaml

# The host's /proc, /sys and / are mounted read-only so Alloy's unix exporter
# reports the VM, not the container (see prometheus.exporter.unix in config.alloy).
docker run -d --name alloy --network host --restart always \
  -e MONITOR_INFRA="$INFRA" -e MONITOR_HOST="$(hostname)" -e MONITOR_REGION="$REGION" \
  -e HOST_PROCFS=/host/proc -e HOST_SYSFS=/host/sys -e HOST_ROOTFS=/host/root \
  --env-file "$ENV_FILE" \
  -v "$CONF_DIR":/conf:ro \
  -v /proc:/host/proc:ro -v /sys:/host/sys:ro -v /:/host/root:ro,rslave \
  grafana/alloy:v1.17.1 run /conf/config.alloy
