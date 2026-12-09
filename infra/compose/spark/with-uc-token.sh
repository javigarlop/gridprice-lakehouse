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
#
# OPENLINEAGE_URL, when set (dagster-code only), also adds the OpenLineage Spark listener and its
# package, sending events there (ADR 0018). Only to this container's copy: the shared file stays
# without it, so the role sessions' offline package cache never needs the jar.
set -eu

OPENLINEAGE_PACKAGE=io.openlineage:openlineage-spark_2.13:1.55.0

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
conf=/opt/spark/conf/spark-defaults.conf
sed "s|^\(spark\.sql\.catalog\.[a-z_]*\.token\)[[:space:]]*$|\1 $token|" \
  /opt/twin/spark-defaults.conf > "$conf"

if [ -n "${OPENLINEAGE_URL:-}" ]; then
  sed -i "s|^\(spark\.jars\.packages[[:space:]].*\)$|\1,$OPENLINEAGE_PACKAGE|" "$conf"
  cat >> "$conf" <<EOF
spark.extraListeners                         io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.transport.type             http
spark.openlineage.transport.url              $OPENLINEAGE_URL
spark.openlineage.transport.timeoutInMillis  2000
spark.openlineage.namespace                  gridprice_twin
EOF
fi

exec "$@"
