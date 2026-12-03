#!/usr/bin/env bash
# Deliver synthetic data to an environment's landing Volume, leaving out erased customers.
# Usage: deliver-synthetic.sh dev|prod [generator options, e.g. --date 2026-12-03 --days 3]
#
# Used by the Generate synthetic data workflow (prod, signed in as gridprice-ci through
# DATABRICKS_* variables) and by make upload-synthetic-dev (dev, CLI profile).
#
# 1. Download <landing>/control/erased_customers.txt, written by the erasure job (ADR 0011).
#    If the Volume has no such file, no one was ever erased. Any other failure stops the
#    delivery: delivering without the list could bring an erased person back.
# 2. Generate into a fresh temporary folder, so only these days are uploaded (a local landing/
#    keeps older files, which may still hold an erased customer).
# 3. Upload to raw/<dataset>/. A new day is a new file, which starts the ingest job; a
#    re-delivered day overwrites the same path, which starts nothing and isn't reloaded.
set -euo pipefail

env=${1:?usage: deliver-synthetic.sh dev|prod [generator options]}
[[ $env =~ ^(dev|prod)$ ]] || { echo "unknown environment: $env" >&2; exit 2; }
shift
volume=dbfs:/Volumes/gridprice_$env/landing
# In GitHub Actions the CLI signs in from DATABRICKS_* variables; locally, from a profile.
profile=()
[[ -n ${DATABRICKS_PROFILE:-} ]] && profile=(-p "$DATABRICKS_PROFILE")

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
erased=$work/erased_customers.txt

listing=$(databricks fs ls "$volume/control" "${profile[@]}" -o json)
if jq -e 'any(.[]; .name == "erased_customers.txt")' <<<"$listing" >/dev/null; then
  databricks fs cp "$volume/control/erased_customers.txt" "$erased" "${profile[@]}"
else
  : >"$erased"
fi
echo "Leaving out $(grep -c . "$erased" || true) erased customer(s)"

uv run python -m gridprice.ingestion.synthetic --out "$work/landing" --erased "$erased" "$@"

for dataset in tariffs customers meters readings; do
  target=$volume/raw/$dataset
  databricks fs mkdirs "$target" "${profile[@]}"
  databricks fs cp -r --overwrite "$work/landing/$dataset" "$target" "${profile[@]}"
  echo "$dataset: $(find "$work/landing/$dataset" -name '*.parquet' | wc -l | tr -d ' ') files"
done
