#!/usr/bin/env bash
# Run each statement of a SQL file on a Databricks SQL warehouse.
# Usage: run-sql.sh FILE   (uses DATABRICKS_PROFILE, default "gridprice";
#                           DATABRICKS_WAREHOUSE_ID, default the first warehouse)
# Statements are split on ";" at the end of a line, so keep each statement's
# closing ";" at the end of its line and don't put ";" inside comments.
set -euo pipefail

file=${1:?usage: run-sql.sh FILE}
profile=${DATABRICKS_PROFILE:-gridprice}
warehouse=${DATABRICKS_WAREHOUSE_ID:-$(databricks warehouses list -p "$profile" -o json |
  python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["id"])')}

python3 - "$file" <<'PY' | while IFS= read -r -d '' statement; do
import re, sys
sql = re.sub(r"--[^\n]*", "", open(sys.argv[1]).read())
for statement in re.split(r";\s*$", sql, flags=re.M):
    if statement.strip():
        sys.stdout.write(statement.strip() + "\0")
PY
  echo "> ${statement%%$'\n'*}"
  body=$(python3 -c 'import json, sys; print(json.dumps({"warehouse_id": sys.argv[1], "statement": sys.argv[2], "wait_timeout": "50s"}))' "$warehouse" "$statement")
  databricks api post /api/2.0/sql/statements -p "$profile" --json "$body" |
    python3 -c 'import json, sys
status = json.load(sys.stdin)["status"]
print("  " + status["state"])
sys.exit(status["state"] != "SUCCEEDED")'
done
