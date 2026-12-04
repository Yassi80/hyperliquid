#!/usr/bin/env bash
# Check which exchanges answer from a GCP zone before moving the VM there. For each zone:
# create a throwaway e2-micro (no service account), let its startup script curl each venue,
# read the results from the serial console, delete the VM. Costs a fraction of a cent.
#   bash deploy/gcp/geo-test.sh                          # europe-west1-b europe-north1-a
#   bash deploy/gcp/geo-test.sh europe-west3-a ...       # other zones
# 200 = reachable; 451/403 = geo-blocked. (Hyperliquid answers a GET with 405: reachable.)
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
# shellcheck source=/dev/null
source deploy/gcp/gcp.env
ZONES=("$@")
[ ${#ZONES[@]} -gt 0 ] || ZONES=(europe-west1-b europe-north1-a)

STARTUP=$(mktemp -t geo-test.XXXXXX)
trap 'rm -f "$STARTUP"' EXIT
cat > "$STARTUP" <<'EOF'
#!/bin/bash
for u in https://api.binance.com/api/v3/ping https://fapi.binance.com/fapi/v1/ping \
         https://api.bybit.com/v5/market/time https://www.okx.com/api/v5/public/time \
         https://api.exchange.coinbase.com/time https://api.hyperliquid.xyz/info ; do
  echo "GEOTEST $u $(curl -s -o /dev/null -w '%{http_code}' -m 10 "$u")"
done
echo "GEOTEST ip-country $(curl -s -m 10 https://ipinfo.io/country)"
echo "GEOTEST DONE"
EOF

for zone in "${ZONES[@]}"; do
  name="geo-test-${zone}"
  echo "== $zone"
  gcloud compute instances create "$name" --project "$PROJECT" --zone "$zone" \
    --machine-type e2-micro --image-family debian-12 --image-project debian-cloud \
    --no-service-account --no-scopes --metadata-from-file startup-script="$STARTUP" --quiet >/dev/null
  out=""
  for _ in $(seq 1 30); do
    sleep 10
    out=$(gcloud compute instances get-serial-port-output "$name" --project "$PROJECT" \
            --zone "$zone" 2>/dev/null | grep -o 'GEOTEST .*' || true)
    grep -q 'GEOTEST DONE' <<<"$out" && break
  done
  grep -v 'GEOTEST DONE' <<<"$out" | sed 's/^GEOTEST /   /' || echo "   (no result within 5 min)"
  gcloud compute instances delete "$name" --project "$PROJECT" --zone "$zone" --quiet >/dev/null
done
