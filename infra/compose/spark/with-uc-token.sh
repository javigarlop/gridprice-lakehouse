#!/bin/sh
# Entrypoint of the twin's Spark containers (spark, dagster-code): write Spark's config with the
# Unity Catalog token filled in, then run the container's command (ADR 0012).
#
# UC OSS runs with authorization on, so every client needs a token. The jobs use the server's
# admin token, which the server rewrites at every start into its config folder (the uc-conf
# volume, mounted read-only here). spark-pipelines ignores --conf, so the token has to be in
# spark-defaults.conf: this copies the repo's file into /opt/spark/conf, with each empty
# "spark.sql.catalog.<name>.token" line given the token. The container's own filesystem holds
# the result, so the token never lands in the repo.
#
# UC_TOKEN, when set, is used instead: a role user's token, so Spark reads as that role
# (make twin-sql-as).
set -eu

token_file=${UC_TOKEN_FILE:-/twin/uc-conf/token.txt}
if [ -n "${UC_TOKEN:-}" ]; then
  token=$UC_TOKEN
elif [ -s "$token_file" ]; then
  token=$(cat "$token_file")
else
  echo "with-uc-token: no Unity Catalog token in $token_file (is uc up?)" >&2
  exit 1
fi
# The Spark image has no conf folder of its own; it's Spark's default SPARK_CONF_DIR.
mkdir -p /opt/spark/conf
sed "s|^\(spark\.sql\.catalog\.[a-z_]*\.token\)[[:space:]]*$|\1 $token|" \
  /opt/twin/spark-defaults.conf > /opt/spark/conf/spark-defaults.conf

exec "$@"
