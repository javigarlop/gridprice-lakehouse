#!/usr/bin/env bash
# Give gridprice-ci a new OAuth secret and store it, with the client ID and the
# workspace host, as GitHub Actions secrets of this repo.
#
# The secret goes straight from the Databricks CLI into `gh secret set` through
# a pipe: it is never printed, written to a file or kept in a variable.
# Run it on purpose, to set up CI or to rotate before the old secret expires;
# each run creates one more valid secret, so delete the old one afterwards
# (the script lists them). Needs `gh` signed in with access to this repo.
set -euo pipefail

profile=${DATABRICKS_PROFILE:-gridprice}
name=gridprice-ci
lifetime_days=${LIFETIME_DAYS:-365}

read -r sp_id app_id < <(databricks service-principals list -p "$profile" -o json |
  python3 -c 'import json, sys
matches = [sp for sp in json.load(sys.stdin) if sp.get("displayName") == sys.argv[1]]
if not matches:
    sys.exit(f"{sys.argv[1]} not found: run make ci-identity first")
print(matches[0]["id"], matches[0]["applicationId"])' "$name")

host=$(python3 -c 'import configparser, os, sys
cfg = configparser.ConfigParser()
cfg.read(os.path.expanduser("~/.databrickscfg"))
print(cfg[sys.argv[1]]["host"].rstrip("/"))' "$profile")

echo "Creating a ${lifetime_days}-day secret for $name and storing it in GitHub"
databricks service-principal-secrets-proxy create "$sp_id" -p "$profile" \
  --lifetime "$((lifetime_days * 86400))s" -o json |
  python3 -c 'import json, sys; sys.stdout.write(json.load(sys.stdin)["secret"])' |
  gh secret set DATABRICKS_CLIENT_SECRET
gh secret set DATABRICKS_CLIENT_ID --body "$app_id"
gh secret set DATABRICKS_HOST --body "$host"

echo "Secrets of $name (delete old ones with:"
echo "  databricks service-principal-secrets-proxy delete $sp_id <SECRET_ID> -p $profile)"
databricks service-principal-secrets-proxy list "$sp_id" -p "$profile" -o json |
  python3 -c 'import json, sys
for s in json.load(sys.stdin):
    print("  %s  %s  created %s  expires %s" % (s.get("id"), s.get("status"), s.get("create_time"), s.get("expire_time")))'
