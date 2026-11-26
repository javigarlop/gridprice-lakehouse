#!/usr/bin/env bash
# Make sure the gridprice-ci service principal exists, and print its application ID.
#
# GitHub Actions signs in to Databricks as this service principal (OAuth
# machine-to-machine), not as a person. Bundles have no service principal
# resource, so it is created here, like the catalogs. Safe to re-run: an
# existing principal is reused. It gets USE CATALOG on the prod catalog here
# (the catalog is outside the bundle); the schema and Volume grants are in the
# bundle's prod target.
set -euo pipefail

profile=${DATABRICKS_PROFILE:-gridprice}
name=gridprice-ci

lookup() {
  databricks service-principals list -p "$profile" -o json |
    python3 -c 'import json, sys
matches = [sp for sp in json.load(sys.stdin) if sp.get("displayName") == sys.argv[1]]
print(matches[0]["applicationId"] if matches else "")' "$name"
}

app_id=$(lookup)
if [[ -z $app_id ]]; then
  echo "Creating service principal $name"
  databricks service-principals create -p "$profile" --display-name "$name" --active >/dev/null
  app_id=$(lookup)
else
  echo "Service principal $name already exists"
fi
echo "Application ID: $app_id"

infra/databricks/run-sql.sh <(echo "GRANT USE CATALOG ON CATALOG gridprice_prod TO \`$app_id\`;")
