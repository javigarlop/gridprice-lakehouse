"""Erasure in the landing files, on real Parquet files in a temporary Volume layout."""

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from gridprice.erasure import landing


@pytest.fixture
def root(tmp_path: Path) -> Path:
    """Two delivery days of customers and meters, and readings for two zones."""
    for day in ("2026-12-01", "2026-12-02"):
        (tmp_path / "customers").mkdir(exist_ok=True)
        pq.write_table(
            pa.table({"customer_id": ["C000001", "C000002"], "email": ["a@x.es", "b@x.es"]}),
            tmp_path / "customers" / f"{day}.parquet",
        )
        (tmp_path / "meters").mkdir(exist_ok=True)
        pq.write_table(
            pa.table(
                {
                    "meter_id": ["ES-000001-0", "ES-000002-0", "ES-000002-1"],
                    "customer_id": ["C000001", "C000002", "C000002"],
                }
            ),
            tmp_path / "meters" / f"{day}.parquet",
        )
    for zone, meters in (("ES", ["ES-000001-0", "ES-000002-0", "ES-000002-1"]), ("NL", ["NL-1"])):
        (tmp_path / "readings" / zone).mkdir(parents=True)
        pq.write_table(
            pa.table({"meter_id": meters, "kwh": [1.0] * len(meters)}),
            tmp_path / "readings" / zone / "2026-12-01.parquet",
        )
    return tmp_path


METERS = ["ES-000002-0", "ES-000002-1"]


def test_scan_counts_the_person_rows_per_dataset(root: Path) -> None:
    assert landing.scan(root, ["C000002"], METERS) == {
        "landing/customers": 2,
        "landing/meters": 4,
        "landing/readings": 2,
    }


def test_erase_rewrites_only_files_that_hold_the_person_and_keeps_everyone_else(
    root: Path,
) -> None:
    untouched = root / "readings" / "NL" / "2026-12-01.parquet"
    before = untouched.stat().st_mtime_ns
    assert landing.erase(root, ["C000002"], METERS) == {
        "landing/customers": 2,
        "landing/meters": 4,
        "landing/readings": 2,
    }
    assert landing.scan(root, ["C000002"], METERS) == dict.fromkeys(
        ("landing/customers", "landing/meters", "landing/readings"), 0
    )
    customers = pq.read_table(root / "customers" / "2026-12-01.parquet")
    assert customers.to_pylist() == [{"customer_id": "C000001", "email": "a@x.es"}]
    assert pq.read_table(root / "readings" / "ES" / "2026-12-01.parquet")[
        "meter_id"
    ].to_pylist() == ["ES-000001-0"]
    assert untouched.stat().st_mtime_ns == before


def test_no_temporary_file_is_left_in_the_volume(root: Path) -> None:
    landing.erase(root, ["C000002"], METERS)
    assert sorted(p.name for p in (root / "customers").iterdir()) == [
        "2026-12-01.parquet",
        "2026-12-02.parquet",
    ]


def test_erasing_again_removes_nothing(root: Path) -> None:
    landing.erase(root, ["C000002"], METERS)
    assert set(landing.erase(root, ["C000002"], METERS).values()) == {0}


def test_a_customer_without_meters_leaves_readings_alone(root: Path) -> None:
    assert landing.erase(root, ["C000001"], [])["landing/readings"] == 0


def test_publish_erased_writes_one_sorted_id_per_line(tmp_path: Path) -> None:
    path = tmp_path / "control" / "erased_customers.txt"
    landing.publish_erased(path, ["C000009", "C000002"])
    assert path.read_text() == "C000002\nC000009\n"
    landing.publish_erased(path, [])
    assert path.read_text() == ""


def test_keep_mtime_rewrites_the_file_but_keeps_its_modification_time(root: Path) -> None:
    file = root / "customers" / "2026-12-01.parquet"
    os.utime(file, ns=(1_000_000_000, 1_000_000_000))
    landing.erase(root, ["C000002"], METERS, keep_mtime=True)
    assert file.stat().st_mtime_ns == 1_000_000_000
    assert pq.read_table(file)["customer_id"].to_pylist() == ["C000001"]


def test_without_keep_mtime_a_rewritten_file_is_newer(root: Path) -> None:
    file = root / "customers" / "2026-12-01.parquet"
    os.utime(file, ns=(1_000_000_000, 1_000_000_000))
    landing.erase(root, ["C000002"], METERS)
    assert file.stat().st_mtime_ns > 1_000_000_000
