"""Twin smoke test: Spark writes a Delta table registered in Unity Catalog OSS and reads it back.

Runs inside the spark container (make twin-smoke). Creates the catalog and schema through the
Unity Catalog REST API if they don't exist; Spark can't create catalogs.
"""

import json
import os
import shutil
import sys
import urllib.error
import urllib.request

from pyspark.sql import SparkSession

UC = os.environ["UC_URI"] + "/api/2.1/unity-catalog"
CATALOG, SCHEMA, TABLE = "gridprice_twin", "smoke", "delta_roundtrip"
TABLE_DIR = f"/twin/warehouse/{CATALOG}/{SCHEMA}/{TABLE}"
LOCATION = f"file://{TABLE_DIR}"
# CREATE TABLE and INSERT: two Delta commits.
EXPECTED_VERSIONS = 2


def ensure(path: str, body: dict[str, str]) -> None:
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        f"{UC}/{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()  # noqa: S310 - fixed local URL
        print(f"created {path[:-1]} {body['name']}")
    except urllib.error.HTTPError as error:
        if "ALREADY_EXISTS" not in error.read().decode():
            raise
        print(f"{path[:-1]} {body['name']} already exists")


ensure("catalogs", {"name": CATALOG, "comment": "Open-source twin of gridprice_<env>"})
ensure("schemas", {"name": SCHEMA, "catalog_name": CATALOG, "comment": "Twin smoke tests"})

spark = SparkSession.builder.appName("twin-smoke").getOrCreate()
name = f"{CATALOG}.{SCHEMA}.{TABLE}"

# An external table: DROP TABLE only removes it from the catalog. Without deleting its files,
# CREATE TABLE at the same location would pick up the old Delta log and its rows.
spark.sql(f"DROP TABLE IF EXISTS {name}")
shutil.rmtree(TABLE_DIR, ignore_errors=True)
spark.sql(
    f"CREATE TABLE {name} (bidding_zone STRING, price_eur_mwh DOUBLE) "
    f"USING DELTA LOCATION '{LOCATION}'"
)
spark.sql(f"INSERT INTO {name} VALUES ('ES', 61.5), ('NL', 88.0), ('DE_LU', 92.25)")  # noqa: S608

# Table names in these queries come from the constants above, not from input.
query = f"SELECT bidding_zone, price_eur_mwh FROM {name} ORDER BY bidding_zone"  # noqa: S608
rows = spark.sql(query).collect()
history = spark.sql(f"DESCRIBE HISTORY {name}").count()
provider = spark.sql(f"DESCRIBE TABLE EXTENDED {name}").where("col_name = 'Provider'").first()

print("rows:", [tuple(r) for r in rows])
print("delta versions:", history, "| provider:", provider and provider["data_type"])
ok = [r["bidding_zone"] for r in rows] == ["DE_LU", "ES", "NL"] and history >= EXPECTED_VERSIONS
print("SMOKE TEST PASSED" if ok else "SMOKE TEST FAILED")
spark.stop()
sys.exit(0 if ok else 1)
