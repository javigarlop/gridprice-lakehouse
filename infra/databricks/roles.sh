#!/usr/bin/env bash
# Make sure the three governance roles exist as service principals, and print their
# application IDs.
#
# Unity Catalog grants only to account-level principals. Free Edition has no account console,
# and a group made in the workspace is workspace-local: GRANT fails with
# PRINCIPAL_DOES_NOT_EXIST (ADR 0009). A service principal made in the workspace can be
# granted to, as gridprice-ci shows, so each role is one. Bundles have no service principal
# resource, so they are created here, like the catalogs. Safe to re-run: an existing
# principal is reused. Grants are not made here; they live in governance/databricks/.
set -euo pipefail

profile=${DATABRICKS_PROFILE:-gridprice}

lookup() {
  databricks service-principals list -p "$profile" -o json |
    python3 -c 'import json, sys
matches = [sp for sp in json.load(sys.stdin) if sp.get("displayName") == sys.argv[1]]
print(matches[0]["applicationId"] if matches else "")' "$1"
}

for role in engineer analyst auditor; do
  name=gridprice-$role
  app_id=$(lookup "$name")
  if [[ -z $app_id ]]; then
    echo "Creating service principal $name"
    databricks service-principals create -p "$profile" --display-name "$name" --active >/dev/null
    app_id=$(lookup "$name")
  else
    echo "Service principal $name already exists"
  fi
  echo "  $name: $app_id"
done
