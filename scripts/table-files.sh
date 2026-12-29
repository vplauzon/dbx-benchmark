#!/usr/bin/env bash
# Prints one JSON line with the table's file counts. Run it from Azure Cloud Shell.
#
#   bash scripts/table-files.sh [interval seconds]
#
# With an interval it repeats until interrupted, to follow fragmentation during a run.
#   active_files / active_bytes   data files in the current table version (DESCRIBE DETAIL)
#   blobs / blob_bytes            everything in the table folder: data files still referenced,
#                                 data files removed but not yet vacuumed, and _delta_log
#   log_blobs                     the _delta_log part of blobs
# Needs Storage Blob Data Reader on the storage account.
set -euo pipefail

interval=${1:-}
[[ -z $interval || $interval =~ ^[0-9]+$ ]] || { echo "invalid interval: $interval" >&2; exit 1; }

cd "$(dirname "$0")/.."
source ./bench.env
source ./scripts/lib.sh

az account set -s "$SUBSCRIPTION_ID"

sample() {
  local location detail marker page totals
  location=$(uc_table_location "$ZEROBUS_TABLE")
  [[ -n $location ]] || { echo "table $ZEROBUS_TABLE not found" >&2; return 1; }
  abfss_parse "$location"
  detail=$(dbx_sql "DESCRIBE DETAIL $ZEROBUS_TABLE")

  totals='{"blobs": 0, "blob_bytes": 0, "log_blobs": 0}'
  marker=
  while :; do
    # --include m exposes hdi_isfolder, which marks directories on a hierarchical namespace.
    page=$(az storage blob list --auth-mode login --only-show-errors \
      --account-name "$abfss_account" -c "$abfss_container" --prefix "$abfss_path/" \
      --include m --num-results 5000 --show-next-marker ${marker:+--marker "$marker"} -o json)
    totals=$(jq --argjson totals "$totals" --arg log "$abfss_path/_delta_log/" '
      [.[] | select(has("name")) | select((.metadata.hdi_isfolder // "") != "true")] as $files
      | $totals
      | .blobs += ($files | length)
      | .blob_bytes += ($files | map(.properties.contentLength) | add // 0)
      | .log_blobs += ($files | map(select(.name | startswith($log))) | length)' <<<"$page")
    marker=$(jq -r 'map(select(has("nextMarker"))) | .[0].nextMarker // empty' <<<"$page")
    [[ -n $marker ]] || break
  done

  jq -c -n --argjson totals "$totals" \
    --arg timestamp "$(date -u +%FT%TZ)" --arg table "$ZEROBUS_TABLE" \
    --arg active_files "$(dbx_value "$detail" numFiles)" \
    --arg active_bytes "$(dbx_value "$detail" sizeInBytes)" \
    '{timestamp: $timestamp, table: $table,
      active_files: ($active_files | tonumber), active_bytes: ($active_bytes | tonumber)}
     + $totals'
}

sample
while [[ -n $interval ]]; do
  sleep "$interval"
  sample
done
