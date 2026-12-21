#!/usr/bin/env bash
# Forced-command receiver for ProofMesh production Goldbach Adapter (pm-goldbach-adapter) deploys.
# Installed at /usr/local/libexec/proofmesh-prod-goldbach-adapter-deploy (root:root, 0755)
# and invoked via a locked-down sudoers wrapper from ~proofmesh-release/.ssh/authorized_keys.
#
# Expected stdin: tar.gz archive containing:
#   bin/pm-goldbach-adapter          (x86_64 static ELF binary)
#   bin/pm-goldbach-adapter.sha256   ("<hex>  bin/pm-goldbach-adapter" or "<hex>  pm-goldbach-adapter")
set -euo pipefail

PROD_DIR="/opt/proofmesh/production"
RELEASES_DIR="${PROD_DIR}/goldbach-adapter-releases"
BIN_DIR="/opt/proofmesh/bin"
BIN_LINK="${BIN_DIR}/pm-goldbach-adapter"
PREV_LINK="${BIN_DIR}/pm-goldbach-adapter.previous"
LOCK_FILE="${PROD_DIR}/.deploy-goldbach-adapter.lock"
GATEWAY_ENV="/etc/proofmesh/goldbach-gateway.env"
ADAPTER_ENV="/etc/proofmesh/goldbach-adapter.env"
SERVICE_NAME="proofmesh-goldbach-adapter.service"
SERVICE_USER="proofmesh-gateway"
SERVICE_GROUP="proofmesh-gateway"
KEEP_RELEASES=5
MIN_FREE_KB=$((4 * 1024 * 1024))

sha="${1:-${SSH_ORIGINAL_COMMAND:-}}"
sha="$(printf '%s' "$sha" | tr -d ' \t\r\n' | tr '[:upper:]' '[:lower:]')"
if [[ ! "$sha" =~ ^[0-9a-f]{7,40}$ ]]; then
  echo "Rejected deploy: invalid release SHA '${sha}'" >&2
  exit 1
fi
short_sha="${sha:0:12}"

mkdir -p "$RELEASES_DIR" "$BIN_DIR"
exec 9>"$LOCK_FILE"
flock -w 120 9

avail_kb="$(df -Pk "$PROD_DIR" | awk 'NR==2 {print $4}')"
if [[ ! "$avail_kb" =~ ^[0-9]+$ ]] || [ "$avail_kb" -lt "$MIN_FREE_KB" ]; then
  echo "Rejected deploy: insufficient free disk space on ${PROD_DIR} (${avail_kb} KiB < ${MIN_FREE_KB} KiB)" >&2
  exit 1
fi

stage="$(mktemp -d "${RELEASES_DIR}/.adapter-stage-${short_sha}-XXXXXX")"
cleanup() {
  rm -rf "$stage"
}
trap cleanup EXIT

tar -xzf - -C "$stage" --no-same-owner --no-same-permissions

if find "$stage" -type l | grep -q .; then
  echo "Rejected archive: symbolic links are not allowed" >&2
  exit 1
fi

for req in "bin/pm-goldbach-adapter" "bin/pm-goldbach-adapter.sha256"; do
  if [ ! -f "${stage}/${req}" ] || [ ! -s "${stage}/${req}" ]; then
    echo "Rejected archive: missing or empty ${req}" >&2
    exit 1
  fi
done

expected_sha="$(awk 'NR==1 {print tolower($1)}' "${stage}/bin/pm-goldbach-adapter.sha256")"
actual_sha="$(sha256sum "${stage}/bin/pm-goldbach-adapter" | awk '{print $1}')"
if [[ ! "$expected_sha" =~ ^[0-9a-f]{64}$ ]] || [ "$expected_sha" != "$actual_sha" ]; then
  echo "Rejected archive: pm-goldbach-adapter sha256 mismatch" >&2
  exit 1
fi

chmod 0755 "$stage" "${stage}/bin" "${stage}/bin/pm-goldbach-adapter"
chmod 0644 "${stage}/bin/pm-goldbach-adapter.sha256"

echo "==> Pre-switch check: pm-goldbach-adapter binary self-check..."
runuser -u "$SERVICE_USER" -- "${stage}/bin/pm-goldbach-adapter" --help 9>&- >/dev/null

if [ ! -f "$GATEWAY_ENV" ] || [ ! -f "$ADAPTER_ENV" ]; then
  echo "Rejected deploy: missing Goldbach adapter environment files" >&2
  exit 1
fi

prev_bin=""
if [ -L "$BIN_LINK" ]; then
  prev_bin="$(readlink -e -- "$BIN_LINK" || true)"
elif [ -e "$BIN_LINK" ]; then
  echo "Refusing to replace non-symlink ${BIN_LINK}" >&2
  exit 1
fi

ts="$(date -u +%Y%m%dT%H%M%SZ)"
deployed_at="${ts:0:4}-${ts:4:2}-${ts:6:2}T${ts:9:2}:${ts:11:2}:${ts:13:2}Z"

target="${RELEASES_DIR}/${short_sha}-${ts}"
mkdir -p "$target"
install -o root -g "$SERVICE_GROUP" -m 0755 "${stage}/bin/pm-goldbach-adapter" "${target}/pm-goldbach-adapter"
install -o root -g "$SERVICE_GROUP" -m 0644 "${stage}/bin/pm-goldbach-adapter.sha256" "${target}/pm-goldbach-adapter.sha256"
printf 'sha=%s\ndeployed_at=%s\n' "$sha" "$deployed_at" > "${target}/release.txt"
chown -R "root:${SERVICE_GROUP}" "$target"
chmod 0755 "$target"
chmod 0644 "${target}/release.txt"

new_bin="${target}/pm-goldbach-adapter"
echo "==> Switching ${BIN_LINK} -> ${new_bin} (prev: ${prev_bin:-none})"
ln -sfn "$new_bin" "${BIN_DIR}/.pm-goldbach-adapter.next"
mv -Tf "${BIN_DIR}/.pm-goldbach-adapter.next" "$BIN_LINK"

rollback() {
  echo "ERROR: ${SERVICE_NAME} failed health check; rolling back to ${prev_bin:-none}" >&2
  journalctl -u "$SERVICE_NAME" -n 30 --no-pager >&2 || true
  if [ -n "$prev_bin" ] && [ -x "$prev_bin" ]; then
    ln -sfn "$prev_bin" "${BIN_DIR}/.pm-goldbach-adapter.rollback"
    mv -Tf "${BIN_DIR}/.pm-goldbach-adapter.rollback" "$BIN_LINK"
    systemctl restart "$SERVICE_NAME" || true
  fi
  rm -rf "$target"
  exit 1
}

echo "==> Restarting ${SERVICE_NAME}..."
if ! systemctl restart "$SERVICE_NAME"; then
  rollback
fi

sleep 2
if ! systemctl is-active --quiet "$SERVICE_NAME"; then
  rollback
fi
pid1="$(systemctl show -p MainPID --value "$SERVICE_NAME")"
sleep 3
if ! systemctl is-active --quiet "$SERVICE_NAME"; then
  rollback
fi
pid2="$(systemctl show -p MainPID --value "$SERVICE_NAME")"
if [ -z "$pid1" ] || [ "$pid1" = "0" ] || [ "$pid1" != "$pid2" ]; then
  echo "ERROR: ${SERVICE_NAME} restarted unexpectedly during stability window (${pid1} -> ${pid2})" >&2
  rollback
fi

echo "==> Post-switch check: pm-goldbach-adapter status..."
if ! status_json="$(
  set -a
  # shellcheck disable=SC1090
  source "$GATEWAY_ENV"
  # shellcheck disable=SC1090
  source "$ADAPTER_ENV"
  set +a
  env_vars="$(awk -F= '/^[A-Za-z_][A-Za-z0-9_]*=/{printf "%s,", $1}' "$GATEWAY_ENV" "$ADAPTER_ENV" | sed 's/,$//')"
  runuser -u "$SERVICE_USER" -w "$env_vars" -- "$BIN_LINK" status 9>&-
)"; then
  rollback
fi
if ! jq -e '.project_id == "goldbach" and .desk == "goldbach"' <<<"$status_json" >/dev/null 2>&1; then
  echo "ERROR: unexpected pm-goldbach-adapter status JSON" >&2
  rollback
fi

if [ -n "$prev_bin" ] && [ "$prev_bin" != "$new_bin" ] && [ -x "$prev_bin" ]; then
  ln -sfn "$prev_bin" "${BIN_DIR}/.pm-goldbach-adapter.prev.next"
  mv -Tf "${BIN_DIR}/.pm-goldbach-adapter.prev.next" "$PREV_LINK"
fi

curr_dir="$(dirname "$(readlink -f "$BIN_LINK" 2>/dev/null || true)")"
prev_dir="$(dirname "$(readlink -f "$PREV_LINK" 2>/dev/null || true)")"
count=0
while IFS= read -r dir; do
  [ -z "$dir" ] && continue
  count=$((count + 1))
  if [ "$count" -gt "$KEEP_RELEASES" ] && [ "$dir" != "$curr_dir" ] && [ "$dir" != "$prev_dir" ]; then
    echo "==> Pruning old goldbach-adapter release: ${dir}"
    rm -rf "$dir"
  fi
done < <(ls -1dt "${RELEASES_DIR}"/* 2>/dev/null || true)

echo "DEPLOY_OK component=goldbach-adapter sha=${sha} release=${target} pid=${pid2}"
