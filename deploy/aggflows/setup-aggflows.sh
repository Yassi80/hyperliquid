#!/usr/bin/env bash
# Install or update aggflows collection (aggr-server + InfluxDB in Docker) on the VM.
# Run as root from the unpacked deploy/aggflows directory (push.sh does this):
#   sudo bash setup-aggflows.sh
# Idempotent. It never touches the hlflows recorder. aggr-server restarts only when its
# image or config changed (a restart leaves a short gap in aggregated data).
set -euo pipefail

SRC="$(cd "$(dirname "$0")" && pwd)"
APP=/opt/aggflows                # compose project + aggr-server clone (kept across deploys)
CONF=/etc/aggflows               # aggr.config.json (mounted read-only)
DATA=/var/lib/aggflows           # influx/ and aggr-products/
AGGR_REPO=https://github.com/Tucsky/aggr-server
AGGR_COMMIT=aed6102

echo "== Docker"
if ! command -v docker >/dev/null || ! docker compose version >/dev/null 2>&1 \
   || ! command -v git >/dev/null; then
  # A broken third-party repository (e.g. Caddy's) must not stop the install.
  apt-get update -qq || echo "   (apt-get update reported errors; continuing)"
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq ca-certificates curl git >/dev/null
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  # shellcheck source=/dev/null
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc]" \
       "https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
       > /etc/apt/sources.list.d/docker.list
  apt-get update -qq || echo "   (apt-get update reported errors; continuing)"
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker-ce docker-ce-cli \
    containerd.io docker-buildx-plugin docker-compose-plugin >/dev/null
fi
systemctl enable --now docker >/dev/null
docker --version
docker compose version

echo "== directories"
install -d -m 755 "$APP" "$CONF" "$DATA" "$DATA/influx" "$DATA/aggr-products"

echo "== aggr-server at $AGGR_COMMIT"
if [ ! -d "$APP/aggr-server/.git" ]; then
  git clone -q "$AGGR_REPO" "$APP/aggr-server"
fi
if ! git -C "$APP/aggr-server" cat-file -e "$AGGR_COMMIT^{commit}" 2>/dev/null; then
  git -C "$APP/aggr-server" fetch -q origin
fi
git -C "$APP/aggr-server" -c advice.detachedHead=false checkout -q --force "$AGGR_COMMIT"
git -C "$APP/aggr-server" clean -qfdx
HEAD_SHORT=$(git -C "$APP/aggr-server" rev-parse --short=7 HEAD)
[ "$HEAD_SHORT" = "$AGGR_COMMIT" ] || { echo "aggr-server is at $HEAD_SHORT, expected $AGGR_COMMIT" >&2; exit 1; }
git -C "$APP/aggr-server" log -1 --format='   %h %ad %s' --date=short
# Local fixes on top of the pinned commit (see docs/aggflows/deviations.md). checkout
# --force + clean above reset the tree, so they apply from scratch on every run.
for p in "$SRC"/patches/*.patch; do
  [ -e "$p" ] || continue
  git -C "$APP/aggr-server" apply "$p"
  echo "   patched: $(basename "$p")"
done

echo "== compose files and config"
python3 -m json.tool "$SRC/aggr.config.json" >/dev/null   # refuse a broken config
OLD_SUM=$(sha256sum "$CONF/aggr.config.json" 2>/dev/null | cut -d' ' -f1 || true)
install -m 644 "$SRC/Dockerfile.aggr" "$SRC/docker-compose.yml" "$SRC/.dockerignore" "$APP/"
install -m 755 "$SRC/check.sh" "$SRC/validate.py" "$APP/"
install -m 644 "$SRC/aggr.config.json" "$CONF/aggr.config.json"
NEW_SUM=$(sha256sum "$CONF/aggr.config.json" | cut -d' ' -f1)

echo "== build and start"
cd "$APP"
docker compose build -q aggr
CONTAINER=$(docker compose ps -q aggr 2>/dev/null || true)
docker compose up -d                       # recreates aggr only if its image changed
if [ -n "$CONTAINER" ] && [ -n "$OLD_SUM" ] && [ "$OLD_SUM" != "$NEW_SUM" ] \
   && [ "$(docker compose ps -q aggr)" = "$CONTAINER" ]; then
  echo "   config changed: restarting aggr"
  docker compose restart aggr
fi
docker image prune -f >/dev/null           # drop images replaced by a rebuild
docker compose ps

echo "== done. Status: sudo bash $APP/check.sh"
