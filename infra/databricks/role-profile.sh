#!/usr/bin/env bash
# Give a governance role's service principal a short-lived OAuth secret, and save it as the CLI
# profile gridprice-<role> in ~/.databrickscfg, so queries can run as that role (ADR 0009).
# Usage: role-profile.sh analyst|engineer|auditor|analyst-es   (LIFETIME_DAYS, default 7)
#
# The secret goes from the CLI's JSON straight into the config file: it is never printed or
# kept in a shell variable. Each run adds one more valid secret; it expires on its own, and
# old ones can be deleted (the script lists them). The profile stays on this machine only.
set -euo pipefail

role=${1:?usage: role-profile.sh analyst|engineer|auditor|analyst-es}
[[ $role =~ ^(analyst|engineer|auditor|analyst-es)$ ]] || { echo "unknown role: $role" >&2; exit 2; }
profile=${DATABRICKS_PROFILE:-gridprice}
name=gridprice-$role
lifetime_days=${LIFETIME_DAYS:-7}

read -r sp_id app_id < <(databricks service-principals list -p "$profile" -o json |
  python3 -c 'import json, sys
matches = [sp for sp in json.load(sys.stdin) if sp.get("displayName") == sys.argv[1]]
if not matches:
    sys.exit(f"{sys.argv[1]} not found: run make roles first")
print(matches[0]["id"], matches[0]["applicationId"])' "$name")

echo "Creating a ${lifetime_days}-day secret for $name and saving profile $name"
databricks service-principal-secrets-proxy create "$sp_id" -p "$profile" \
  --lifetime "$((lifetime_days * 86400))s" -o json |
  python3 -c 'import configparser, json, os, re, sys
secret = json.load(sys.stdin)["secret"]
source, target, client_id = sys.argv[1:4]
path = os.path.expanduser("~/.databrickscfg")
cfg = configparser.RawConfigParser(default_section="__none__")
cfg.read(path)
host = cfg[source]["host"]
# Replace only the target section (or append it); the rest of the file, comments
# included, stays as it is.
text = open(path).read()
text = re.sub(rf"^\[{re.escape(target)}\]\n(?:(?!\[).*\n?)*", "", text, flags=re.M)
section = f"[{target}]\nhost          = {host}\nclient_id     = {client_id}\nclient_secret = {secret}\n"
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as f:
    f.write(text.rstrip("\n") + "\n\n" + section)' "$profile" "$name" "$app_id"

echo "Secrets of $name (delete old ones with:"
echo "  databricks service-principal-secrets-proxy delete $sp_id <SECRET_ID> -p $profile)"
databricks service-principal-secrets-proxy list "$sp_id" -p "$profile" -o json |
  python3 -c 'import json, sys
for s in json.load(sys.stdin):
    print("  %s  %s  expires %s" % (s.get("id"), s.get("status"), s.get("expire_time")))'
