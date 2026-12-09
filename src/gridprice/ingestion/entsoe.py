"""Fetch ENTSO-E day-ahead prices into the landing zone as Parquet.

One file per bidding zone and delivery day, at ``landing/prices/<zone>/<YYYY-MM-DD>.parquet``.
The zone and day are also columns in the file, so the folders are deliberately not
Hive-style (``key=value``): readers would otherwise get each column twice, with clashing
types. Re-running a day overwrites its file, so fetches and backfills are idempotent.
"""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import requests
from entsoe.exceptions import NoMatchingDataError

log = logging.getLogger(__name__)

ZONES = ("ES", "NL", "DE_LU")
# SDAC delivery days run from midnight to midnight CET/CEST for all three zones.
MARKET_TZ = "Europe/Brussels"
VALID_MTU_MINUTES = frozenset({15, 60})

# The landing file format, fixed here so it doesn't change with the installed pandas version
# (pandas 2 writes nanosecond timestamps, pandas 3 microseconds). Bronze infers its schema from
# these files, so a change here is a schema change downstream.
LANDING_SCHEMA = pa.schema(
    [
        pa.field("bidding_zone", pa.string()),
        pa.field("delivery_date", pa.date32()),
        pa.field("mtu_start_utc", pa.timestamp("us", tz="UTC")),
        pa.field("mtu_minutes", pa.int64()),
        pa.field("price_eur_mwh", pa.float64()),
        pa.field("fetched_at_utc", pa.timestamp("us", tz="UTC")),
    ]
)


class NoPricesError(ValueError):
    """ENTSO-E has no prices for a zone and delivery day, at least not yet.

    It happens: on 2026-11-29, NL and DE_LU had nothing for 2026-11-21 while ES did.
    """


class MissingPricesError(Exception):
    """Raised by run() after it wrote every other zone and day."""

    def __init__(self, missing: list[tuple[str, date]], written: list[Path]) -> None:
        self.missing = missing
        self.written = written
        days = ", ".join(f"{zone} {day}" for zone, day in missing)
        super().__init__(f"no prices for {days}")


class PriceClient(Protocol):
    def query_day_ahead_prices(
        self, country_code: str, start: pd.Timestamp, end: pd.Timestamp
    ) -> pd.Series: ...


def delivery_window(day: date) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Start and end of a delivery day in market time; 23, 24 or 25 hours long."""
    start = pd.Timestamp(day.isoformat(), tz=MARKET_TZ)
    return start, start + pd.DateOffset(days=1)


def to_frame(prices: pd.Series, zone: str, day: date, fetched_at: datetime) -> pd.DataFrame:
    """Turn the client's price series into one row per market time unit (MTU)."""
    start, end = delivery_window(day)
    prices = prices.sort_index()
    prices = prices[(prices.index >= start) & (prices.index < end)]
    if prices.empty:
        raise NoPricesError(f"no prices for {zone} on {day}")

    starts = prices.index.tz_convert("UTC")
    # Each MTU ends where the next one starts; the last one ends at midnight.
    ends = starts[1:].append(pd.DatetimeIndex([end.tz_convert("UTC")]))
    minutes = ((ends - starts) / pd.Timedelta(minutes=1)).astype(int)
    if not set(minutes) <= VALID_MTU_MINUTES:
        found = sorted(set(minutes))
        raise ValueError(f"gap or unexpected resolution for {zone} on {day}: {found} minutes")

    return pd.DataFrame(
        {
            "bidding_zone": zone,
            "delivery_date": day,
            "mtu_start_utc": starts,
            "mtu_minutes": minutes,
            "price_eur_mwh": prices.to_numpy(dtype="float64"),
            "fetched_at_utc": pd.Timestamp(fetched_at),
        }
    )


def fetch_day(client: PriceClient, zone: str, day: date, fetched_at: datetime) -> pd.DataFrame:
    start, end = delivery_window(day)
    try:
        prices = client.query_day_ahead_prices(zone, start, end)
    except NoMatchingDataError:
        # ENTSO-E answers "No matching data found" for a day it hasn't published yet, such as
        # tomorrow before about 12:45 CET (seen on 2026-12-01). Other times it returns an
        # empty or out-of-window series, which to_frame() rejects with the same error.
        raise NoPricesError(f"no prices for {zone} on {day}") from None
    return to_frame(prices, zone, day, fetched_at)


def landing_path(root: Path, zone: str, day: date) -> Path:
    return root / "prices" / zone / f"{day.isoformat()}.parquet"


def write_landing(frame: pd.DataFrame, root: Path) -> Path:
    zone = str(frame["bidding_zone"].iat[0])
    day = frame["delivery_date"].iat[0]
    path = landing_path(root, zone, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False, schema=LANDING_SCHEMA)
    return path


def tomorrow_in_market() -> date:
    """Day-ahead prices for tomorrow are published around 12:45 CET today."""
    return (datetime.now(ZoneInfo(MARKET_TZ)) + timedelta(days=1)).date()


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=None,
        help="first delivery day, YYYY-MM-DD (default: tomorrow)",
    )
    parser.add_argument("--days", type=int, default=1, help="number of days to fetch")
    parser.add_argument("--zones", nargs="+", default=list(ZONES), choices=ZONES)
    parser.add_argument("--out", type=Path, default=Path("landing"), help="landing root")
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="write synthetic prices instead of fetching (no token; the twin in CI, ADR 0019)",
    )
    return parser.parse_args(argv)


def run(client: PriceClient, days: Sequence[date], zones: Sequence[str], out: Path) -> list[Path]:
    """Fetch and write every zone and day; return the files written.

    A zone-day ENTSO-E has no prices for is skipped, and the rest still get written. If any were
    skipped, MissingPricesError is raised at the end. Any other problem with a day, such as a
    gap inside it, stops the run: that may mean the data is being read wrong.
    """
    fetched_at = datetime.now(UTC)
    paths: list[Path] = []
    missing: list[tuple[str, date]] = []
    for day in days:
        for zone in zones:
            try:
                frame = fetch_day(client, zone, day, fetched_at)
            except NoPricesError as error:
                log.warning("skipped: %s", error)
                missing.append((zone, day))
                continue
            path = write_landing(frame, out)
            log.info("wrote %s", path)
            paths.append(path)
    if missing:
        raise MissingPricesError(missing, paths)
    return paths


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)
    first = args.date or tomorrow_in_market()
    days = [first + timedelta(days=i) for i in range(args.days)]

    if args.synthetic:
        from gridprice.ingestion.synthetic.prices import SyntheticPriceClient  # noqa: PLC0415

        run(SyntheticPriceClient(), days, args.zones, args.out)
        return 0

    from entsoe.entsoe import EntsoePandasClient  # noqa: PLC0415 - keeps tests free of the HTTP client

    api_key = os.environ["ENTSOE_API_KEY"]
    client = EntsoePandasClient(api_key=api_key, timeout=60, retry_delay=10)
    try:
        run(client, days, args.zones, args.out)
    except MissingPricesError as error:
        # Exit 1 so the workflow run shows as failed; it still uploads the files written.
        log.error("%s (wrote %d files)", error, len(error.written))
        return 1
    except requests.HTTPError as error:
        # entsoe-py leaves ENTSO-E's reason, an XML body, out of the message (a 403 on
        # 2026-12-01 said only "Forbidden"), so log the body too, without the token.
        body = error.response.text if error.response is not None else ""
        log.error("%s\n%s", error, body[:2000].replace(api_key, "<hidden>"))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
