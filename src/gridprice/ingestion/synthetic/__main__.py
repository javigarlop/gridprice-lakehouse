"""Write synthetic deliveries into the landing zone, one set of files per delivery day.

For each delivery day D:

- ``tariffs/D.parquet``, ``customers/D.parquet``, ``meters/D.parquet``: snapshots as of D;
- ``readings/<zone>/D.parquet``: the readings delivered on D (mostly for D-1).

Folders aren't Hive-style, as in the prices fetch (gridprice.ingestion.entsoe): the zone and
day are columns too. Rerunning a day rewrites the same files with the same content.

``--erased FILE`` (one customer ID per line) leaves those customers out: no snapshot rows, meters
or readings, as a CRM would after a GDPR erasure (ADR 0011). They are removed after the day is
generated, so every other customer's data is exactly what it would have been.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pandera.pandas as pa
import pyarrow

from gridprice.ingestion.synthetic import schemas
from gridprice.ingestion.synthetic.model import EPOCH
from gridprice.ingestion.synthetic.population import Population
from gridprice.ingestion.synthetic.readings import Readings
from gridprice.ingestion.synthetic.tariffs import tariffs_on

log = logging.getLogger(__name__)

DEFAULT_SEED = 20261129
DEFAULT_CUSTOMERS = 2000


def write(
    frame: pd.DataFrame, path: Path, schema: pyarrow.Schema, check: pa.DataFrameSchema
) -> Path:
    """Validate ``frame`` against the delivery promise, then write it in the fixed format."""
    check.validate(frame, lazy=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False, schema=schema)
    return path


def read_erased(path: Path) -> frozenset[str]:
    """Customer IDs in ``path``, one per line; blank lines and # comments are ignored."""
    lines = (line.split("#", 1)[0].strip() for line in path.read_text().splitlines())
    return frozenset(line for line in lines if line)


def generate_day(
    population: Population,
    readings: Readings,
    day: date,
    out: Path,
    erased: frozenset[str] = frozenset(),
) -> list[Path]:
    customers, meters = population.on(day)
    # Every meter they ever had: the day's meters include removed ones (removed_on set).
    erased_meters = meters.loc[meters["customer_id"].isin(erased), "meter_id"]
    customers = customers[~customers["customer_id"].isin(erased)]
    meters = meters[~meters["customer_id"].isin(erased)]
    delivered = readings.delivery(day)
    delivered = delivered[~delivered["meter_id"].isin(erased_meters)]
    paths = [
        write(tariffs_on(population.seed, day), out / "tariffs" / f"{day}.parquet",
              schemas.TARIFFS, schemas.TARIFFS_CHECK),
        write(customers.assign(snapshot_date=day), out / "customers" / f"{day}.parquet",
              schemas.CUSTOMERS, schemas.CUSTOMERS_CHECK),
        write(meters.assign(snapshot_date=day), out / "meters" / f"{day}.parquet",
              schemas.METERS, schemas.METERS_CHECK),
    ]  # fmt: skip
    for zone, rows in delivered.groupby("bidding_zone", sort=True):
        path = out / "readings" / str(zone) / f"{day}.parquet"
        paths.append(write(rows, path, schemas.READINGS, schemas.READINGS_CHECK))
    return paths


def run(
    days: Sequence[date],
    customers: int,
    seed: int,
    out: Path,
    erased: frozenset[str] = frozenset(),
) -> list[Path]:
    population = Population(seed, customers)
    readings = Readings(population)
    paths = []
    if erased:
        log.info("leaving out %d erased customer(s)", len(erased))
    for day in days:
        written = generate_day(population, readings, day, out, erased)
        log.info("delivery %s: %d files", day, len(written))
        paths.extend(written)
    return paths


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="last delivery day, YYYY-MM-DD (default: today, UTC)",
    )
    parser.add_argument(
        "--days", type=int, default=1, help="number of delivery days, ending on --date"
    )
    parser.add_argument("--customers", type=int, default=DEFAULT_CUSTOMERS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--out", type=Path, default=Path("landing"), help="landing root")
    parser.add_argument(
        "--erased", type=Path, default=None, help="file of erased customer IDs to leave out"
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    last = args.date or datetime.now(UTC).date()
    days = [last - timedelta(days=offset) for offset in reversed(range(args.days))]
    if days[0] <= EPOCH:
        raise SystemExit(f"the first delivery day is {EPOCH + timedelta(days=1)}")
    erased = read_erased(args.erased) if args.erased else frozenset()
    run(days, args.customers, args.seed, args.out, erased)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
