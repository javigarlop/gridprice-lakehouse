#!/usr/bin/env bash
# Make sure the governance roles exist as service principals, and print their application IDs:
# engineer, analyst, auditor (ADR 0009) and analyst-es, an analyst of Spain's rows only (ADR 0014).
#
# Unity Catalog grants only to account-level principals. Free Edition has no account console,
# and a group made in the workspace is workspace-local: GRANT fails with
# PRINCIPAL_DOES_NOT_EXIST (ADR 0009). A service principal made in the workspace can be
# granted to, as gridprice-ci shows, so each role is one. Bundles have no service principal
# resource, so they are created here, like the catalogs. Safe to re-run: an existing
# principal is reused. Each role may run SQL on the warehouse (the databricks-sql-access
# entitlement and CAN_USE; without them every SQL call fails before any UC grant is checked).
# Each role also gets USE CATALOG on both catalogs, which shows nothing on its own: the
# catalogs are outside the bundle (make catalogs), so this grant can't live there. The schema
# and table grants live in the bundle and governance/databricks/. The engineer, who sees
# everything, gets read privileges on the whole catalog instead; they are inherited by every
# schema, table and volume in it, future ones included. Read-only: data changes go through
# the bundle and the jobs.
set -euo pipefail

profile=${DATABRICKS_PROFILE:-gridprice}
warehouse=${DATABRICKS_WAREHOUSE_ID:-$(databricks warehouses list -p "$profile" -o json |
  python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["id"])')}

# "<id> <application ID>" of the principal named $1, or nothing.
lookup() {
  databricks service-principals list -p "$profile" -o json |
    python3 -c 'import json, sys
matches = [sp for sp in json.load(sys.stdin) if sp.get("displayName") == sys.argv[1]]
print(matches[0]["id"], matches[0]["applicationId"]) if matches else None' "$1"
}

for role in engineer analyst auditor analyst-es; do
  name=gridprice-$role
  ids=$(lookup "$name")
  if [[ -z $ids ]]; then
    echo "Creating service principal $name"
    databricks service-principals create -p "$profile" --display-name "$name" --active >/dev/null
    ids=$(lookup "$name")
  else
    echo "Service principal $name already exists"
  fi
  read -r sp_id app_id <<<"$ids"
  # SCIM "add" of an entitlement the principal already has changes nothing.
  databricks service-principals patch "$sp_id" -p "$profile" --json '{
    "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
    "Operations": [{"op": "add", "path": "entitlements",
                    "value": [{"value": "databricks-sql-access"}]}]}' >/dev/null
  # permissions update adds to the warehouse's list; it doesn't replace it.
  databricks permissions update warehouses "$warehouse" -p "$profile" --json "{
    \"access_control_list\": [{\"service_principal_name\": \"$app_id\",
                              \"permission_level\": \"CAN_USE\"}]}" >/dev/null
  echo "  $name: $app_id (databricks-sql-access, CAN_USE on warehouse $warehouse)"
  infra/databricks/run-sql.sh <(for catalog in gridprice_dev gridprice_prod; do
    echo "GRANT USE CATALOG ON CATALOG $catalog TO \`$app_id\`;"
    if [[ $role == engineer ]]; then
      echo "GRANT USE SCHEMA, SELECT, READ VOLUME ON CATALOG $catalog TO \`$app_id\`;"
    fi
  done)
done
