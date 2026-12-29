#!/usr/bin/env bash
# Drops and recreates the benchmark table, then deletes the old table's folder in storage.
# Each test then starts at table version 0 with an empty folder, which keeps file counts
# (sql/results.sql, scripts/table-files.sh) specific to that test. Run it from Azure Cloud Shell,
# never while emitters are running.
#
#   bash scripts/reset-table.sh
#
# Needs rights to drop, create and grant on the table, and Storage Blob Data Contributor on
# the storage account. A table reset this way cannot be restored with UNDROP.
set -euo pipefail

cd "$(dirname "$0")/.."
source ./bench.env
source ./scripts/lib.sh

az account set -s "$SUBSCRIPTION_ID"

old_location=$(uc_table_location "$ZEROBUS_TABLE")
if [[ -n $old_location ]]; then
  abfss_parse "$old_location"
  # Managed table folders end in tables/<uuid>. Refuse to delete anything else.
  [[ $abfss_path =~ (^|/)tables/[0-9a-f-]{36}$ ]] ||
    { echo "not a managed table folder, stopping: $old_location" >&2; exit 1; }
  old_container=$abfss_container old_account=$abfss_account old_path=$abfss_path
fi

dbx_sql "DROP TABLE IF EXISTS $ZEROBUS_TABLE" >/dev/null
dbx_sql "CREATE TABLE $ZEROBUS_TABLE (
  event_time TIMESTAMP NOT NULL,
  device_id STRING NOT NULL,
  event_type STRING,
  payload STRING)
CLUSTER BY (event_time)
TBLPROPERTIES ('delta.enableRowTracking' = 'true', 'delta.enableDeletionVectors' = 'true')" >/dev/null
dbx_sql "GRANT MODIFY, SELECT ON TABLE $ZEROBUS_TABLE TO \`$ZEROBUS_SP_APPLICATION_ID\`" >/dev/null
new_location=$(uc_table_location "$ZEROBUS_TABLE")
echo "recreated $ZEROBUS_TABLE at $new_location"

if [[ -n $old_location ]]; then
  if [[ $old_location == "$new_location" ]]; then
    echo "the new table reuses the old folder; nothing deleted" >&2
    exit 1
  fi
  az storage fs directory delete --auth-mode login --only-show-errors \
    --account-name "$old_account" -f "$old_container" -n "$old_path" --yes -o none
  echo "deleted $old_location"
fi
