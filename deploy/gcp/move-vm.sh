#!/usr/bin/env bash
# Move the VM to another zone/region and machine type, keeping its disk (code, config,
# database, Caddy certificate). Run on your Mac from the repo:
#   bash deploy/gcp/move-vm.sh europe-west1-b            # e2-medium, pd-balanced disk
#   MACHINE=e2-medium DISK_TYPE=pd-standard bash deploy/gcp/move-vm.sh europe-north1-a
#
# Steps: reserve a static IP in the new region -> stop the hlflows services and the old VM
# (the recorder flushes cleanly on SIGTERM) -> snapshot its boot disk -> new disk from the
# snapshot in the new zone -> new VM with the same name, service account and tags -> check
# it -> update ZONE/REGION in gcp.env. The old VM, disk and IP are left stopped/reserved for
# rollback; the commands to delete them are printed at the end.
# Recorder gap: from the stop until the new VM boots, typically 5-15 minutes.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
ENV_FILE=deploy/gcp/gcp.env
# shellcheck source=/dev/null
source "$ENV_FILE"

NEW_ZONE="${1:?usage: move-vm.sh NEW_ZONE (e.g. europe-west1-b)}"
NEW_REGION="${NEW_ZONE%-*}"
MACHINE="${MACHINE:-e2-medium}"
DISK_TYPE="${DISK_TYPE:-pd-balanced}"
OLD_ZONE="$ZONE"
OLD_REGION="$REGION"
NEW_IP_NAME="hlflows-ip-$NEW_REGION"
SNAP="hlflows-move-$(date -u +%Y%m%d-%H%M)"
G=(--project "$PROJECT")

[ "$NEW_ZONE" != "$OLD_ZONE" ] || { echo "already in $OLD_ZONE" >&2; exit 1; }

echo "== reading $VM in $OLD_ZONE"
desc() { gcloud compute instances describe "$VM" "${G[@]}" --zone "$OLD_ZONE" --format="$1"; }
SA=$(desc 'get(serviceAccounts[0].email)')
TAGS=$(desc 'value[delimiter=","](tags.items)')
BOOT_DISK=$(basename "$(desc 'get(disks[0].source)')")
DISK_GB=$(gcloud compute disks describe "$BOOT_DISK" "${G[@]}" --zone "$OLD_ZONE" \
            --format='get(sizeGb)')
OLD_IP=$(desc 'get(networkInterfaces[0].accessConfigs[0].natIP)')
echo "   service account: ${SA:-none}"
echo "   tags:            ${TAGS:-none}"
echo "   boot disk:       $BOOT_DISK (${DISK_GB} GB)"
echo "   external IP:     $OLD_IP"
echo
echo "This moves $VM: $OLD_ZONE -> $NEW_ZONE as $MACHINE with a $DISK_TYPE disk."
echo "The recorder stops now and resumes on the new VM (a gap of roughly 5-15 minutes)."
read -r -p "Type 'move' to continue: " ok
[ "$ok" = "move" ] || { echo "aborted"; exit 1; }

echo "== static IP in $NEW_REGION"
if ! gcloud compute addresses describe "$NEW_IP_NAME" "${G[@]}" --region "$NEW_REGION" \
       >/dev/null 2>&1; then
  gcloud compute addresses create "$NEW_IP_NAME" "${G[@]}" --region "$NEW_REGION"
fi
NEW_IP=$(gcloud compute addresses describe "$NEW_IP_NAME" "${G[@]}" --region "$NEW_REGION" \
           --format='get(address)')
echo "   $NEW_IP"

echo "== stopping hlflows on the old VM, then the VM"
gcloud compute ssh "$VM" "${G[@]}" --zone "$OLD_ZONE" -- \
  'sudo systemctl stop hlflows-dashboard.timer hlflows-sync.timer hlflows-backup.timer \
     hlflows-dashboard.service hlflows-recorder.service && sync'
gcloud compute instances stop "$VM" "${G[@]}" --zone "$OLD_ZONE"

echo "== snapshot $SNAP"
gcloud compute snapshots create "$SNAP" "${G[@]}" \
  --source-disk "$BOOT_DISK" --source-disk-zone "$OLD_ZONE"

echo "== disk $VM in $NEW_ZONE"
gcloud compute disks create "$VM" "${G[@]}" --zone "$NEW_ZONE" \
  --source-snapshot "$SNAP" --type "$DISK_TYPE" --size "${DISK_GB}GB"

echo "== VM $VM in $NEW_ZONE"
create=(gcloud compute instances create "$VM" "${G[@]}" --zone "$NEW_ZONE"
        --machine-type "$MACHINE" --disk "name=$VM,boot=yes,auto-delete=yes"
        --address "$NEW_IP")
if [ -n "$SA" ]; then create+=(--service-account "$SA" --scopes cloud-platform); fi
if [ -n "$TAGS" ]; then create+=(--tags "$TAGS"); fi
"${create[@]}"

echo "== waiting for SSH"
# --quiet: answer gcloud's prompts with their defaults (a hidden prompt would hang here);
# errors stay visible; ConnectTimeout keeps each attempt short while the VM boots.
for i in $(seq 1 20); do
  if gcloud compute ssh "$VM" "${G[@]}" --zone "$NEW_ZONE" --quiet \
       --ssh-flag=-oConnectTimeout=10 -- true </dev/null; then break; fi
  [ "$i" -lt 20 ] || { echo "no SSH after ~5 min; check the serial console" >&2; exit 1; }
  sleep 15
done

echo "== services on the new VM"
gcloud compute ssh "$VM" "${G[@]}" --zone "$NEW_ZONE" -- \
  'free -m | head -2; systemctl is-active hlflows-recorder caddy 2>&1 | paste -sd" "; \
   systemctl list-timers "hlflows-*" --no-pager | head -6'

echo "== updating $ENV_FILE (ZONE=$NEW_ZONE, REGION=$NEW_REGION)"
sed -i.bak -e "s#^ZONE=[^ ]*#ZONE=$NEW_ZONE#" -e "s#^REGION=[^ ]*#REGION=$NEW_REGION#" "$ENV_FILE"
rm -f "$ENV_FILE.bak"

cat <<DONE

== done. The new VM is $VM in $NEW_ZONE at $NEW_IP.

Next:
  1. Point ${WEB_HOST:-your DuckDNS name} at $NEW_IP (duckdns.org, or
     curl "https://www.duckdns.org/update?domains=SUBDOMAIN&token=TOKEN&ip=$NEW_IP").
     Caddy keeps its certificate; the site works as soon as DNS updates.
  2. Check: gcloud compute ssh $VM --zone $NEW_ZONE -- hlflows status

Rollback (before the cleanup below): delete the new VM, then restart the old one:
  gcloud compute instances delete $VM --project $PROJECT --zone $NEW_ZONE
  gcloud compute instances start  $VM --project $PROJECT --zone $OLD_ZONE
  and set ZONE=$OLD_ZONE / REGION=$OLD_REGION back in $ENV_FILE.

Cleanup after a day or two of the new VM running fine (the old static IP is billed
at the unattached rate while the old VM is stopped):
  gcloud compute instances delete $VM --project $PROJECT --zone $OLD_ZONE      # also deletes its disk if auto-delete is on
  gcloud compute disks list --project $PROJECT --filter="zone:$OLD_ZONE"         # confirm no disk is left
  gcloud compute addresses list --project $PROJECT --filter="region:$OLD_REGION" # then delete the old one:
  gcloud compute addresses delete ADDRESS_NAME --project $PROJECT --region $OLD_REGION
  gcloud compute snapshots delete $SNAP --project $PROJECT
DONE
