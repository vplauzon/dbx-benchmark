#!/usr/bin/env bash
# Shows the emitter state, last metrics and last log lines on every running VM.
set -euo pipefail

cd "$(dirname "$0")/.."
source ./bench.env

az account set -s "$SUBSCRIPTION_ID"
query="[?virtualMachineScaleSet.id && ends_with(virtualMachineScaleSet.id, '/$VMSS_NAME') && powerState=='VM running'].name"
for vm in $(az vm list -g "$RESOURCE_GROUP" -d --query "$query" -o tsv); do
  echo "=== $vm"
  az vm run-command invoke -g "$RESOURCE_GROUP" -n "$vm" --command-id RunShellScript \
    --scripts 'systemctl is-active dbx-emitter; tail -n 2 /var/log/dbx-benchmark/metrics.jsonl; tail -n 5 /var/log/dbx-benchmark/emitter.log' \
    --query 'value[0].message' -o tsv
done
