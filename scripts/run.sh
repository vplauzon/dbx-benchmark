#!/usr/bin/env bash
# Starts one run on every running VM of the scale set. Run it from Azure Cloud Shell.
#
#   bash scripts/run.sh <run-id> <total MB/min> [streams per VM] [duration s] [record bytes]
#
# The total is split evenly across VMs. The emitter runs as a systemd unit, so a Cloud
# Shell disconnect does not stop it. This script does not start or deallocate VMs.
set -euo pipefail

run_id=${1:?run id}
total=${2:?total MB/min}
streams=${3:-1}
duration=${4:-300}
record_size=${5:-1000}

cd "$(dirname "$0")/.."
source ./bench.env

for value in "$run_id" "$total" "$streams" "$duration" "$record_size"; do
  [[ $value =~ ^[A-Za-z0-9._-]+$ ]] || { echo "invalid argument: $value" >&2; exit 1; }
done

az account set -s "$SUBSCRIPTION_ID"
query="[?virtualMachineScaleSet.id && ends_with(virtualMachineScaleSet.id, '/$VMSS_NAME') && powerState=='VM running'].name"
mapfile -t vms < <(az vm list -g "$RESOURCE_GROUP" -d --query "$query" -o tsv)
if (( ${#vms[@]} == 0 )); then
  echo "no running VM in $VMSS_NAME" >&2
  exit 1
fi

per_vm=$(awk -v total="$total" -v n="${#vms[@]}" 'BEGIN { printf "%.6f", total / n }')
# Run Command can take a while to reach every VM, so agree on a start time.
start_at=$(( $(date +%s) + 120 ))
echo "run=$run_id vms=${#vms[@]} MB/min per VM=$per_vm start=$(date -u -d "@$start_at" +%FT%TZ)"

pids=()
for vm in "${vms[@]}"; do
  script=$(cat <<NODE
set -eu
curl -fsSL --retry 5 "https://raw.githubusercontent.com/$GITHUB_REPO/$EMITTER_RELEASE/scripts/bootstrap.sh" -o /tmp/dbx-bootstrap.sh
bash /tmp/dbx-bootstrap.sh "$GITHUB_REPO" "$EMITTER_RELEASE"
mkdir -p /var/log/dbx-benchmark
systemd-run --unit=dbx-emitter --collect \\
  --property=StandardOutput=append:/var/log/dbx-benchmark/metrics.jsonl \\
  --property=StandardError=append:/var/log/dbx-benchmark/emitter.log \\
  --property=LimitNOFILE=65536 \\
  --setenv=ZEROBUS_ENDPOINT="$ZEROBUS_ENDPOINT" \\
  --setenv=DATABRICKS_WORKSPACE_URL="$DATABRICKS_WORKSPACE_URL" \\
  --setenv=ZEROBUS_TABLE="$ZEROBUS_TABLE" \\
  --setenv=KEY_VAULT_URL="$KEY_VAULT_URL" \\
  --setenv=MANAGED_IDENTITY_CLIENT_ID="$MANAGED_IDENTITY_CLIENT_ID" \\
  /opt/dbx-benchmark/dbx-emitter \\
  --run-id "$run_id" --node "$vm" --target-mb-per-min "$per_vm" --streams "$streams" \\
  --duration-seconds "$duration" --record-size "$record_size" --start-at-epoch "$start_at"
NODE
)
  az vm run-command invoke -g "$RESOURCE_GROUP" -n "$vm" --command-id RunShellScript \
    --scripts "$script" --query 'value[0].message' -o tsv &
  pids+=($!)
done

failed=0
for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
# Run Command reports success even when the script inside failed, so check each VM.
echo "Submitted. Check each VM with: bash scripts/status.sh"
exit "$failed"
