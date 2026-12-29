#!/usr/bin/env bash
# Starts one run on every running VM of the scale set. Run it from Azure Cloud Shell.
#
#   bash scripts/run.sh <run-id> <total MB/min> [streams per VM] [duration] [record bytes] [start UTC]
#
#   duration   e.g. 90s, 10m, 1h (default 5m)
#   start UTC  e.g. 2026-12-29T15:00:00Z. Every node starts then and stops at start + duration.
#              Default: the next whole minute at least 2 min + 20 s per VM from now, which
#              leaves time to deploy to every VM.
#
# The total is split evenly across VMs. The emitter runs as a systemd unit, so a Cloud
# Shell disconnect does not stop it. This script does not start or deallocate VMs.
set -euo pipefail

run_id=${1:?run id}
total=${2:?total MB/min}
streams=${3:-1}
duration=${4:-5m}
record_size=${5:-1000}
start=${6:-}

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

if [[ -n $start ]]; then
  start_epoch=$(date -u -d "$start" +%s) || { echo "invalid start time: $start" >&2; exit 1; }
else
  earliest=$(( $(date +%s) + 120 + 20 * ${#vms[@]} ))
  start_epoch=$(( (earliest + 59) / 60 * 60 ))
fi
(( start_epoch > $(date +%s) )) || { echo "start time is in the past: $start" >&2; exit 1; }
start_at=$(date -u -d "@$start_epoch" +%FT%TZ)

per_vm=$(awk -v total="$total" -v n="${#vms[@]}" 'BEGIN { printf "%.6f", total / n }')
echo "run=$run_id vms=${#vms[@]} MB/min per VM=$per_vm start=$start_at duration=$duration"

# The secret is passed on the CLI when bench.env sets it; otherwise each VM reads Key Vault.
if [[ -n ${ZEROBUS_CLIENT_ID:-} && -n ${ZEROBUS_CLIENT_SECRET:-} ]]; then
  credentials=$(printf -- '--client-id %q --client-secret %q' "$ZEROBUS_CLIENT_ID" "$ZEROBUS_CLIENT_SECRET")
else
  credentials=$(printf -- '--key-vault-url %q --managed-identity-client-id %q' "$KEY_VAULT_URL" "$MANAGED_IDENTITY_CLIENT_ID")
fi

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
  /opt/dbx-benchmark/dbx-emitter \\
  --endpoint "$ZEROBUS_ENDPOINT" --workspace-url "$DATABRICKS_WORKSPACE_URL" --table "$ZEROBUS_TABLE" \\
  $credentials \\
  --run-id "$run_id" --node "$vm" --target-mb-per-min "$per_vm" --streams "$streams" \\
  --duration "$duration" --record-size "$record_size" --start-at "$start_at"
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
