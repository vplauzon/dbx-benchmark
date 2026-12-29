# shellcheck shell=bash
# Shared helpers for the Cloud Shell scripts. Source it after bench.env.
# Needs az (signed in), curl and jq.

# Azure Databricks first-party application ID, used as the token audience.
DATABRICKS_RESOURCE=2ff814a6-3304-4ab8-85cb-cd0e6f879c1d

dbx_token() {
  az account get-access-token --resource "$DATABRICKS_RESOURCE" --query accessToken -o tsv
}

# Runs one statement on $SQL_WAREHOUSE_ID and prints the response JSON.
# Waits for a stopped warehouse to start. Fails unless the statement succeeds.
dbx_sql() {
  local token response id state
  token=$(dbx_token)
  response=$(jq -n --arg warehouse "$SQL_WAREHOUSE_ID" --arg statement "$1" \
      '{warehouse_id: $warehouse, statement: $statement, wait_timeout: "30s",
        on_wait_timeout: "CONTINUE", disposition: "INLINE", format: "JSON_ARRAY"}' |
    curl -fsS -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d @- \
      "$DATABRICKS_WORKSPACE_URL/api/2.0/sql/statements")
  id=$(jq -r .statement_id <<<"$response")
  state=$(jq -r .status.state <<<"$response")
  while [[ $state == PENDING || $state == RUNNING ]]; do
    sleep 3
    response=$(curl -fsS -H "Authorization: Bearer $token" \
      "$DATABRICKS_WORKSPACE_URL/api/2.0/sql/statements/$id")
    state=$(jq -r .status.state <<<"$response")
  done
  if [[ $state != SUCCEEDED ]]; then
    echo "SQL $state: $(jq -r '.status.error.message // empty' <<<"$response")" >&2
    return 1
  fi
  printf '%s\n' "$response"
}

# Prints one column of the first row of a dbx_sql response. Usage: dbx_value <json> <column>
dbx_value() {
  jq -r --arg column "$2" \
    '(.manifest.schema.columns | map(.name) | index($column)) as $i | .result.data_array[0][$i]' \
    <<<"$1"
}

# Prints the storage location of a Unity Catalog table, or nothing if the table does not exist.
uc_table_location() {
  local body status
  body=$(mktemp)
  status=$(curl -sS -o "$body" -w '%{http_code}' -H "Authorization: Bearer $(dbx_token)" \
    "$DATABRICKS_WORKSPACE_URL/api/2.1/unity-catalog/tables/$1")
  case $status in
    200) jq -r '.storage_location // empty' "$body" ;;
    404) ;;
    *) echo "reading table $1: HTTP $status $(cat "$body")" >&2; rm -f "$body"; return 1 ;;
  esac
  rm -f "$body"
}

# Splits abfss://<container>@<account>.dfs.core.windows.net/<path> into the globals
# abfss_container, abfss_account and abfss_path (no leading or trailing slash).
# shellcheck disable=SC2034  # the globals are read by the calling script
abfss_parse() {
  [[ $1 =~ ^abfss://([^@/]+)@([^./]+)\.dfs\.core\.windows\.net/(.+[^/])/*$ ]] ||
    { echo "unexpected storage location: $1" >&2; return 1; }
  abfss_container=${BASH_REMATCH[1]}
  abfss_account=${BASH_REMATCH[2]}
  abfss_path=${BASH_REMATCH[3]}
}
