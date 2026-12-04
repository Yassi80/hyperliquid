#!/usr/bin/env bash
# Deploy aggflows collection (aggr-server + InfluxDB) to the VM. Run on your Mac from the
# repo:  bash deploy/aggflows/push.sh
# Ships the COMMITTED deploy/aggflows (git HEAD), like deploy/gcp/push.sh, but on its own:
# it doesn't touch the hlflows code or restart the recorder.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
# shellcheck source=/dev/null
source deploy/gcp/gcp.env

if [ -n "$(git status --porcelain deploy/aggflows)" ]; then
  echo "note: uncommitted changes in deploy/aggflows are NOT deployed (deploying $(git rev-parse --short HEAD))"
fi
TARBALL=$(mktemp -t aggflows.XXXXXX).tar.gz
git archive --format=tar.gz -o "$TARBALL" HEAD:deploy/aggflows

gcloud compute scp --project "$PROJECT" --zone "$ZONE" "$TARBALL" "$VM:/tmp/aggflows-deploy.tar.gz"
gcloud compute ssh --project "$PROJECT" --zone "$ZONE" "$VM" -- \
  "rm -rf /tmp/aggflows-deploy && mkdir -p /tmp/aggflows-deploy \
   && tar -xzf /tmp/aggflows-deploy.tar.gz -C /tmp/aggflows-deploy \
   && sudo bash /tmp/aggflows-deploy/setup-aggflows.sh \
   ; rc=\$?; rm -rf /tmp/aggflows-deploy /tmp/aggflows-deploy.tar.gz; exit \$rc"
rm -f "$TARBALL"
