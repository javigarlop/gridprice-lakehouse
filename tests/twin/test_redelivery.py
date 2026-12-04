"""Re-delivery, end to end on the twin: the real pipeline, in its own catalog (make test-twin).

PLAN.md Phase 2 exit gate. Three pipeline runs over a small population (20 customers, two
delivery days), each followed by checks on Silver:

1. **Fresh twin:** empty catalog and checkpoints, first delivery. Also guards the bugs that only
   show on a fresh twin: ``spark-pipelines`` 4.2 resolves ``drop()`` and ``distinct()`` while it
   registers flows, before their inputs exist (ADR 0007, ``gridprice.silver.without``).
2. **Identical re-delivery:** the same days generated again (same paths), a second copy of a
   readings file under a new path, and a re-fetch of the prices with the same values. Silver
   must not change.
3. **Corrected re-delivery:** later readings for some MTUs, a re-fetch with other prices, and a
   corrected tariff snapshot. Silver must take the corrections, without extra rows, in the
   same run: in one ``spark-pipelines`` run, Silver read the Bronze of the run before, which
   this caught (ADR 0008; Bronze and Silver now run one after the other).

Runs in the twin's dagster-code image (Spark, ``spark-pipelines``, Unity Catalog OSS). The
catalog ``gridprice_twin_test`` is dropped and recreated, so the twin's own data is untouched.

**One Spark JVM at a time.** The pipeline's JVM and a test SparkSession together went over the
container's 2.5 GiB and the pipeline's JVM was OOM-killed (2026-12-01). So the test reads
Silver in a short-lived subprocess after each run (``read_tables``), not in a session of its own.
"""

import json
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

twin_uc = pytest.importorskip("twin_uc")
pytest.importorskip("dagster")

import pandas as pd  # noqa: E402
import yaml  # noqa: E402
from gridprice_orchestration.pipeline import PIPELINE_SPECS, run_spark_pipelines  # noqa: E402

from gridprice.ingestion.entsoe import LANDING_SCHEMA, delivery_window, to_frame  # noqa: E402
from gridprice.ingestion.synthetic import schemas  # noqa: E402
from gridprice.ingestion.synthetic.__main__ import DEFAULT_SEED, run  # noqa: E402

pytestmark = pytest.mark.integration

CATALOG = "gridprice_twin_test"
DAYS = (date(2026, 11, 2), date(2026, 11, 3))
D2 = DAYS[1]
ZONES = ("ES", "NL", "DE_LU")
MTUS = len(ZONES) * len(DAYS) * 96
CUSTOMERS = 20
TARIFFS = 9  # 3 plans x 3 countries
PIPELINES = Path(PIPELINE_SPECS[0]).parent
CORRECTED_READINGS = 10
PRICE_CORRECTION = 5.0
CORRECTED_TARIFF = "ES-FIXED"
DRIVER_MEMORY = "768m"

# What each check reads from the catalog after a run. Timestamps as UTC text, so the comparison
# doesn't depend on Python's or Spark's local time zone.
QUERIES = {
    "readings": "SELECT meter_id, date_format(mtu_start_utc, \"yyyy-MM-dd'T'HH:mm:ss\"), "
    "consumption_kwh FROM silver.readings",
    "readings_keys": "SELECT count(*), count(DISTINCT meter_id, mtu_start_utc) "
    "FROM silver.readings",
    "prices": "SELECT bidding_zone, count(*), min(price_eur_mwh), max(price_eur_mwh) "
    "FROM silver.prices GROUP BY bidding_zone",
    "tariffs": "SELECT tariff_id, energy_price_eur_kwh, markup_eur_kwh, "
    "CAST(valid_from AS STRING), CAST(valid_to AS STRING), is_current FROM silver.tariffs",
    "customers": "SELECT count(*) FROM silver.customers",
    "meters": "SELECT count(*) FROM silver.meters",
    "redelivered_in_bronze": "SELECT count(*) FROM bronze.readings "
    "WHERE _source_file LIKE '%redelivered%'",
}
READER = """
import json, sys
from pyspark.sql import SparkSession
catalog, queries = sys.argv[1], json.loads(sys.argv[2])
spark = (SparkSession.builder.appName("redelivery-check")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.catalog.setCurrentCatalog(catalog)
result = {name: [list(row) for row in spark.sql(sql).collect()] for name, sql in queries.items()}
print("RESULT " + json.dumps(result, default=str))
spark.stop()
"""

Tables = dict[str, list[list[Any]]]


def uc(method: str, path: str) -> None:
    request = urllib.request.Request(  # noqa: S310 - fixed local URL
        f"{twin_uc.UC_API}/{path}", headers=twin_uc.headers(), method=method
    )
    try:
        urllib.request.urlopen(request, timeout=30).close()  # noqa: S310 - fixed local URL
    except urllib.error.HTTPError as error:
        if error.code != 404:  # noqa: PLR2004 - HTTP Not Found
            raise


def read_tables() -> Tables:
    """Run ``QUERIES`` in a Spark of its own, which exits before the next pipeline run."""
    process = subprocess.run(  # noqa: S603 - fixed command, no user input
        [sys.executable, "-c", READER, CATALOG, json.dumps(QUERIES)],
        capture_output=True,
        text=True,
        check=False,
        cwd="/tmp",  # noqa: S108 - container scratch directory
    )
    lines = [line for line in process.stdout.splitlines() if line.startswith("RESULT ")]
    log = process.stdout[-3000:] + process.stderr[-3000:]
    assert process.returncode == 0, log
    assert lines, log
    result: Tables = json.loads(lines[-1].removeprefix("RESULT "))
    return result


def readings(tables: Tables) -> set[tuple[str, str, float]]:
    return {(meter, start, kwh) for meter, start, kwh in tables["readings"]}


def tariffs(tables: Tables) -> set[tuple[Any, ...]]:
    return {tuple(row) for row in tables["tariffs"]}


def prices(tables: Tables) -> dict[str, tuple[int, float, float]]:
    return {zone: (count, low, high) for zone, count, low, high in tables["prices"]}


@dataclass
class Twin:
    root: Path

    @property
    def landing(self) -> Path:
        return self.root / "landing" / "raw"

    def run_pipeline(self) -> Tables:
        """Bronze, then Silver, as the Dagster asset runs them."""
        for spec in PIPELINE_SPECS:
            returncode, output = run_spark_pipelines(str(self.root / "pipelines" / Path(spec).name))
            assert returncode == 0, output
        return read_tables()

    def write_prices(self, fetched_at: datetime, price: float, zones: tuple[str, ...]) -> None:
        """A price fetch for both days, in its own run= folder, every MTU at ``price``."""
        run_folder = self.landing / "prices" / f"run={fetched_at:%Y%m%dT%H%M%SZ}"
        for zone in zones:
            for day in DAYS:
                start, end = delivery_window(day)
                index = pd.date_range(start, end, freq="15min", inclusive="left")
                frame = to_frame(pd.Series(price, index=index), zone, day, fetched_at)
                path = run_folder / zone / f"{day}.parquet"
                path.parent.mkdir(parents=True, exist_ok=True)
                frame.to_parquet(path, index=False, schema=LANDING_SCHEMA)


@pytest.fixture(scope="module")
def twin(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Twin]:
    uc("DELETE", f"catalogs/{CATALOG}?force=true")
    twin_uc.ensure("catalogs", {"name": CATALOG, "comment": "Re-delivery test (tests/twin)"})
    for schema in ("bronze", "silver", "gold"):
        twin_uc.ensure("schemas", {"name": schema, "catalog_name": CATALOG, "comment": "test"})

    root = tmp_path_factory.mktemp("redelivery")
    # The twin's spec and pipeline files, pointed at this test's catalog, landing and checkpoints.
    for folder in ("bronze", "bronze_twin", "silver", "gold"):
        shutil.copytree(PIPELINES / folder, root / "pipelines" / folder)
    for path in map(Path, PIPELINE_SPECS):
        spec = yaml.safe_load(path.read_text())
        spec["catalog"] = CATALOG
        spec["storage"] = f"file://{root}/storage/{spec['name']}"
        if "gridprice.landing_path" in spec["configuration"]:
            spec["configuration"]["gridprice.landing_path"] = str(root / "landing" / "raw")
        # A few thousand rows: Spark's default 200 shuffle partitions per window and join made
        # each run take about 5 minutes, almost all of it task overhead.
        spec["configuration"]["spark.sql.shuffle.partitions"] = "4"
        (root / "pipelines" / path.name).write_text(yaml.safe_dump(spec))

    # The Spark config with a smaller driver, for this test's pipeline runs and reads only.
    # spark-pipelines ignores --driver-memory and --conf (spark-defaults.conf wins), but reads
    # the config directory from SPARK_CONF_DIR. With 1g, a run used 2.2 of the container's
    # 2.5 GiB (2026-12-01); the test has a few thousand rows.
    conf = root / "spark-conf"
    shutil.copytree(Path("/opt/spark/conf"), conf)
    defaults = conf / "spark-defaults.conf"
    lines = defaults.read_text().splitlines()
    kept = [line for line in lines if not line.startswith("spark.driver.memory")]
    defaults.write_text("\n".join([*kept, f"spark.driver.memory {DRIVER_MEMORY}", ""]))
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("SPARK_CONF_DIR", str(conf))
        try:
            yield Twin(root)
        finally:
            uc("DELETE", f"catalogs/{CATALOG}?force=true")


@pytest.fixture(scope="module")
def first(twin: Twin) -> Tables:
    """Run 1: a fresh catalog, two delivery days and one price fetch."""
    run(list(DAYS), CUSTOMERS, DEFAULT_SEED, twin.landing)
    twin.write_prices(datetime(2026, 11, 3, 13, 0, tzinfo=UTC), 100.0, ZONES)
    return twin.run_pipeline()


@pytest.fixture(scope="module")
def identical(twin: Twin, first: Tables) -> Tables:  # noqa: ARG001 - runs after run 1
    """Run 2: everything delivered again, with no new content."""
    run(list(DAYS), CUSTOMERS, DEFAULT_SEED, twin.landing)
    again = twin.landing / "readings" / "ES" / f"{D2}.parquet"
    shutil.copy(again, again.with_name(f"{D2}.redelivered.parquet"))
    twin.write_prices(datetime(2026, 11, 3, 14, 0, tzinfo=UTC), 100.0, ZONES)
    return twin.run_pipeline()


@dataclass
class Corrected:
    tables: Tables
    readings: set[tuple[str, str, float]]


@pytest.fixture(scope="module")
def corrected(twin: Twin, identical: Tables) -> Corrected:  # noqa: ARG001 - runs after run 2
    """Run 3: corrections of readings, prices and a tariff snapshot."""
    original = pd.read_parquet(twin.landing / "readings" / "ES" / f"{D2}.parquet")
    meters = pd.read_parquet(twin.landing / "meters" / f"{D2}.parquet")["meter_id"]
    # Known meters, and small positive values, so the corrections pass every rule.
    known = original[original["meter_id"].isin(meters)]
    fixes = known.drop_duplicates(["meter_id", "mtu_start_utc"]).head(CORRECTED_READINGS).copy()
    fixes["consumption_kwh"] = [0.05 + i / 1000 for i in range(len(fixes))]
    fixes["delivered_at_utc"] = fixes["delivered_at_utc"] + pd.Timedelta(days=1)
    # Written as-is, without the generator's Pandera check: the frame was read back from Parquet
    # (microsecond timestamps), and these files are hand-made corrections, not generator output.
    fixes.to_parquet(
        twin.landing / "readings" / "ES" / f"{D2}.correction.parquet",
        index=False,
        schema=schemas.READINGS,
    )

    snapshot = pd.read_parquet(twin.landing / "tariffs" / f"{D2}.parquet")
    fixed = snapshot["tariff_id"] == CORRECTED_TARIFF
    snapshot.loc[fixed, "energy_price_eur_kwh"] += 0.01
    snapshot.loc[fixed, "price_valid_from"] = D2
    snapshot.to_parquet(
        twin.landing / "tariffs" / f"{D2}.correction.parquet", index=False, schema=schemas.TARIFFS
    )

    twin.write_prices(datetime(2026, 11, 3, 15, 0, tzinfo=UTC), 100.0 + PRICE_CORRECTION, ("ES",))
    expected = {
        (r.meter_id, r.mtu_start_utc.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%S"), r.kwh)
        for r in fixes.rename(columns={"consumption_kwh": "kwh"}).itertuples()
    }
    return Corrected(twin.run_pipeline(), expected)


def test_fresh_twin_builds_every_silver_table(first: Tables) -> None:
    total, distinct_keys = first["readings_keys"][0]
    assert total > 0
    assert total == distinct_keys
    assert prices(first) == dict.fromkeys(ZONES, (len(DAYS) * 96, 100.0, 100.0))
    assert len(tariffs(first)) == TARIFFS
    assert first["customers"] == [[CUSTOMERS]]
    assert first["meters"][0][0] >= CUSTOMERS


def test_identical_redelivery_changes_nothing(first: Tables, identical: Tables) -> None:
    assert readings(identical) == readings(first)
    assert tariffs(identical) == tariffs(first)
    assert prices(identical) == prices(first)
    # Bronze did get the extra copy: Silver's dedupe, not Bronze, keeps it out.
    assert identical["redelivered_in_bronze"][0][0] > 0


def test_corrected_readings_replace_the_old_values(first: Tables, corrected: Corrected) -> None:
    after = readings(corrected.tables)
    keys = {(meter, start) for meter, start, _ in corrected.readings}
    assert len(keys) == CORRECTED_READINGS
    assert {row for row in after if row[:2] in keys} == corrected.readings
    # Same keys as before the corrections, and every other value unchanged.
    assert {row[:2] for row in after} == {row[:2] for row in readings(first)}
    assert {row for row in after if row[:2] not in keys} == {
        row for row in readings(first) if row[:2] not in keys
    }


def test_refetched_prices_replace_the_day(corrected: Corrected) -> None:
    per_zone = len(DAYS) * 96
    assert prices(corrected.tables) == {
        "ES": (per_zone, 100.0 + PRICE_CORRECTION, 100.0 + PRICE_CORRECTION),
        "NL": (per_zone, 100.0, 100.0),
        "DE_LU": (per_zone, 100.0, 100.0),
    }


def test_corrected_tariff_snapshot_starts_a_version(corrected: Corrected) -> None:
    after = tariffs(corrected.tables)
    assert len(after) == TARIFFS + 1
    # Rows: tariff_id, energy price, markup, valid_from, valid_to, is_current.
    versions = [row for row in after if row[0] == CORRECTED_TARIFF]
    old, new = sorted(versions, key=lambda row: row[3])
    assert old[4:] == (str(D2), False)
    assert new[3:] == (str(D2), None, True)
    assert new[1] == pytest.approx(old[1] + 0.01)
