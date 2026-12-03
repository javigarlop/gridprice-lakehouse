#!/usr/bin/env bash
# Run one SQL statement on the SQL warehouse and print its state, error and rows.
# Usage: query.sh "SQL"   (DATABRICKS_PROFILE: who runs it, default gridprice;
#                          DATABRICKS_WAREHOUSE_ID: default the first warehouse gridprice sees)
# With DATABRICKS_PROFILE=gridprice-<role> (make role-profile) it runs as that role.
set -euo pipefail

statement=${1:?usage: query.sh "SQL"}
profile=${DATABRICKS_PROFILE:-gridprice}
warehouse=${DATABRICKS_WAREHOUSE_ID:-$(databricks warehouses list -p gridprice -o json |
  python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["id"])')}

body=$(python3 -c 'import json, sys; print(json.dumps({"warehouse_id": sys.argv[1], "statement": sys.argv[2], "wait_timeout": "50s"}))' "$warehouse" "$statement")
# A CLI error (sign-in, entitlement) is printed by the CLI itself; stop there.
response=$(databricks api post /api/2.0/sql/statements -p "$profile" --json "$body")
python3 -c 'import json, sys
r = json.load(sys.stdin)
status = r["status"]
print(status["state"], status.get("error", {}).get("message", ""))
for row in r.get("result", {}).get("data_array", []):
    print("  " + " | ".join("NULL" if v is None else str(v) for v in row))' <<<"$response"
