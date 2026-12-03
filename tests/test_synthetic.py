from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pandera.errors
import pytest

from gridprice.ingestion.synthetic import __main__ as cli
from gridprice.ingestion.synthetic import readings as readings_module
from gridprice.ingestion.synthetic import schemas
from gridprice.ingestion.synthetic.model import EPOCH, MTU_MINUTES
from gridprice.ingestion.synthetic.population import Population, active_meters
from gridprice.ingestion.synthetic.readings import Readings, load_shape
from gridprice.ingestion.synthetic.tariffs import tariffs_on

SEED = 7
DAY = date(2026, 11, 20)


@pytest.fixture(scope="module")
def population() -> Population:
    return Population(SEED, 300)


@pytest.fixture(scope="module")
def readings(population: Population) -> Readings:
    return Readings(population)


def test_the_same_seed_gives_the_same_delivery_in_any_order() -> None:
    first = Readings(Population(SEED, 60)).delivery(DAY)
    other_order = Readings(Population(SEED, 60))
    other_order.delivery(DAY + timedelta(days=3))  # generate a later day first
    pd.testing.assert_frame_equal(first, other_order.delivery(DAY))
    different_seed = Readings(Population(SEED + 1, 60)).delivery(DAY)
    assert not first["consumption_kwh"].equals(different_seed["consumption_kwh"])


def test_population_splits_by_country_with_matching_ibans() -> None:
    customers, meters = Population(SEED, 2000).on(EPOCH)
    assert customers["country_code"].value_counts().to_dict() == {"ES": 800, "NL": 600, "DE": 600}
    assert customers["customer_id"].is_unique
    assert (customers["iban"].str[:2] == customers["country_code"]).all()
    assert len(active_meters(meters, EPOCH)) == len(customers)
    schemas.CUSTOMERS_CHECK.validate(customers)


def test_a_move_changes_address_and_meter(population: Population) -> None:
    end = date(2026, 11, 30)
    customers, meters = population.on(end)
    moved = meters[meters["removed_on"].notna()]
    assert len(moved) > 0
    old = moved.iloc[0]
    day = old["removed_on"]
    new = meters[(meters["customer_id"] == old["customer_id"]) & (meters["installed_on"] == day)]
    assert len(new) == 1
    assert old["meter_id"] in set(active_meters(meters, day - timedelta(days=1))["meter_id"])
    assert old["meter_id"] not in set(active_meters(meters, day)["meter_id"])
    before, _ = population.on(day - timedelta(days=1))
    after, _ = population.on(day)
    customer = old["customer_id"]
    address = ["street_address", "postcode", "city"]
    assert (
        before.set_index("customer_id").loc[customer, address]
        != after.set_index("customer_id").loc[customer, address]
    ).any()
    assert after.set_index("customer_id").loc[customer, "last_changed_on"] == day
    # Every customer keeps exactly one active meter.
    assert active_meters(meters, end)["customer_id"].is_unique
    assert len(active_meters(meters, end)) == len(customers)


def test_tariff_switches_stay_in_the_customers_country(population: Population) -> None:
    before, _ = population.on(EPOCH)
    after, _ = population.on(date(2026, 11, 30))
    switched = (
        before.set_index("customer_id")["tariff_id"] != after.set_index("customer_id")["tariff_id"]
    )
    assert switched.any()
    countries = after.set_index("customer_id")["country_code"]
    tariffs = after.set_index("customer_id")["tariff_id"]
    assert (tariffs.str[:2] == countries).all()


def test_tariff_prices_only_change_on_the_first_of_a_month() -> None:
    days = [EPOCH + timedelta(days=offset) for offset in range(120)]
    history = pd.concat([tariffs_on(SEED, day) for day in days])
    for _, tariff in history.groupby("tariff_id"):
        months = pd.to_datetime(tariff["snapshot_date"]).dt.to_period("M")
        prices = tariff["energy_price_eur_kwh"].fillna(tariff["markup_eur_kwh"])
        assert (prices.groupby(months.to_numpy()).nunique() == 1).all()
        assert all(d.day == 1 for d in tariff["price_valid_from"])
    assert history.groupby("tariff_id")["price_valid_from"].nunique().max() > 1
    schemas.TARIFFS_CHECK.validate(tariffs_on(SEED, DAY))


@pytest.mark.parametrize(
    ("day", "mtus"),
    [
        (date(2026, 11, 23), 96),
        (date(2026, 10, 25), 100),  # autumn clock change: 25 hours
        (date(2027, 3, 28), 92),  # spring clock change: 23 hours
    ],
)
def test_each_meter_reads_every_quarter_hour_including_dst_days(day: date, mtus: int) -> None:
    frame = Readings(Population(SEED, 30)).day(day)
    assert (frame.groupby("meter_id").size() == mtus).all()
    assert (frame["mtu_minutes"] == MTU_MINUTES).all()


def test_consumption_has_an_evening_peak_and_a_plausible_daily_total(readings: Readings) -> None:
    day = readings.day(DAY)
    hours = day["mtu_start_utc"].dt.tz_convert("Europe/Brussels").dt.hour
    by_hour = day.groupby(hours)["consumption_kwh"].mean()
    assert by_hour[19] > 2 * by_hour[3]
    daily = day.groupby("meter_id")["consumption_kwh"].sum().mean()
    assert 5 < daily < 15  # kWh per household per November day
    assert load_shape(np.array([7.5]), weekend=False) > load_shape(np.array([7.5]), weekend=True)


def test_a_delivery_has_late_rows_duplicates_and_defects(readings: Readings) -> None:
    rows = readings.delivery(DAY)
    reading_days = rows["mtu_start_utc"].dt.tz_convert("Europe/Brussels").dt.date
    assert DAY - timedelta(days=1) in set(reading_days)
    assert min(reading_days) < DAY - timedelta(days=1)  # late meter-days from earlier days
    assert rows.duplicated().sum() > 0
    assert (rows["consumption_kwh"] < 0).sum() > 0
    _, meters = readings.population.on(DAY)
    unknown = set(rows["meter_id"]) - set(meters["meter_id"])
    assert len(unknown) == readings_module.UNKNOWN_METER_DAYS
    assert rows.groupby("bidding_zone")["delivered_at_utc"].nunique().eq(1).all()
    schemas.READINGS_CHECK.validate(rows)


def test_every_reading_eventually_arrives_and_corrections_win(readings: Readings) -> None:
    """What Silver will do: union the deliveries, keep the newest row per meter and MTU."""
    # With 300 meters a day has 0.6 corrected meter-days on average: use the first that has one.
    day = next(
        DAY + timedelta(days=offset)
        for offset in range(60)
        if len(readings.corrections(DAY + timedelta(days=offset))) > 0
    )
    truth = readings.day(day)
    last = readings_module.MAX_DELAY_DAYS + readings_module.CORRECTION_DELAY_DAYS
    deliveries = pd.concat(
        readings.delivery(day + timedelta(days=offset)) for offset in range(1, last + 2)
    )
    deliveries = deliveries[deliveries["mtu_start_utc"].isin(truth["mtu_start_utc"])]
    newest = deliveries.sort_values("delivered_at_utc").drop_duplicates(
        ["meter_id", "mtu_start_utc"], keep="last"
    )
    keys = ["meter_id", "mtu_start_utc"]
    merged = truth.merge(newest, on=keys, how="left", suffixes=("_true", "_newest"))
    assert merged["consumption_kwh_newest"].notna().all()  # nothing is lost
    corrected = readings.corrections(day)
    restated = merged[merged["meter_id"].isin(corrected.index)]
    ratio = (
        (restated["consumption_kwh_newest"] / restated["consumption_kwh_true"])
        .groupby(restated["meter_id"])
        .median()
    )
    np.testing.assert_allclose(ratio, corrected.loc[ratio.index], rtol=0.01)


def test_pandera_rejects_a_broken_delivery(population: Population) -> None:
    customers, _ = population.on(DAY)
    broken = customers.copy()
    broken.loc[0, "iban"] = "XX" + broken.loc[0, "iban"][2:]
    with pytest.raises(pandera.errors.SchemaErrors):
        schemas.CUSTOMERS_CHECK.validate(broken, lazy=True)
    rows = Readings(population).delivery(DAY).head(5).copy()
    rows.loc[0, "mtu_start_utc"] += pd.Timedelta(minutes=5)
    with pytest.raises(pandera.errors.SchemaError):
        schemas.READINGS_CHECK.validate(rows)


def test_days_before_the_epoch_are_refused() -> None:
    with pytest.raises(ValueError, match="starts on"):
        Population(SEED, 10).on(EPOCH - timedelta(days=1))
    with pytest.raises(ValueError, match="first delivery"):
        Readings(Population(SEED, 10)).delivery(EPOCH)
    with pytest.raises(SystemExit, match="first delivery day"):
        cli.main(["--date", str(EPOCH), "--customers", "10"])


def test_cli_writes_the_landing_layout_and_reruns_identically(tmp_path: Path) -> None:
    args = ["--date", "2026-11-21", "--days", "2", "--customers", "30", "--out", str(tmp_path)]
    assert cli.main(args) == 0
    files = sorted(str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*.parquet"))
    expected = [
        f"{kind}/{day}.parquet"
        for kind in ("customers", "meters")
        for day in ("2026-11-20", "2026-11-21")
    ] + [f"readings/{zone}/{day}.parquet" for zone in ("DE_LU", "ES", "NL")
         for day in ("2026-11-20", "2026-11-21")] + [
        f"tariffs/{day}.parquet" for day in ("2026-11-20", "2026-11-21")
    ]  # fmt: skip
    assert files == sorted(expected)
    first = pd.read_parquet(tmp_path / "readings" / "NL" / "2026-11-21.parquet")
    assert str(first["mtu_start_utc"].dtype) == "datetime64[us, UTC]"
    cli.main(args)
    pd.testing.assert_frame_equal(
        first, pd.read_parquet(tmp_path / "readings" / "NL" / "2026-11-21.parquet")
    )


def test_erased_customers_are_left_out_and_everyone_else_is_unchanged(tmp_path: Path) -> None:
    # A customer who moved, so they have an old and a new meter, and a second one.
    _, meters = Population(SEED, 300).on(date(2026, 11, 21))
    mover = meters.loc[meters["removed_on"].notna(), "customer_id"].iloc[0]
    erased = {mover, "C000002"}
    their_meters = set(meters.loc[meters["customer_id"].isin(erased), "meter_id"])
    assert len(their_meters) >= 3
    erased_file = tmp_path / "erased.txt"
    erased_file.write_text(f"# erased by the erasure job\n{mover}\n\nC000002\n")
    common = ["--date", "2026-11-21", "--days", "2", "--customers", "300"]
    cli.main([*common, "--out", str(tmp_path / "all")])
    cli.main([*common, "--out", str(tmp_path / "without"), "--erased", str(erased_file)])

    for full in sorted((tmp_path / "all").rglob("*.parquet")):
        frame = pd.read_parquet(full)
        left = pd.read_parquet(tmp_path / "without" / full.relative_to(tmp_path / "all"))
        if "customer_id" in frame:
            gone = frame["customer_id"].isin(erased)
        elif "meter_id" in frame:
            gone = frame["meter_id"].isin(their_meters)
        else:  # tariffs
            gone = pd.Series(False, index=frame.index)
        pd.testing.assert_frame_equal(left, frame[~gone].reset_index(drop=True))
        if full.parent.name in {"customers", "meters"}:
            assert gone.any()


def test_read_erased_ignores_blank_lines_and_comments(tmp_path: Path) -> None:
    path = tmp_path / "erased.txt"
    path.write_text("C000001\n\n  C000002  # moved away\n# C000003\n")
    assert cli.read_erased(path) == {"C000001", "C000002"}
