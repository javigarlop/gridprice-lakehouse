"""Erasure in the landing Volume: find and remove a person's rows in the delivered files.

Every delivery file holds everyone: ``customers/<date>.parquet`` and ``meters/<date>.parquet``
list all customers and meters on that day, and ``readings/<zone>/<date>.parquet`` all of a
zone's readings. So a file can't be deleted; each one holding the person is rewritten without
their rows, under the same name.

An overwrite is safe for the loaders: the file arrival trigger ignores it, Auto Loader doesn't
reprocess a file it has seen (``cloudFiles.allowOverwrites`` is off), and COPY INTO skips loaded
paths. The new file is written to local disk first and then copied over the old one, so no
temporary file ever appears in the Volume, where the ingest job would load it.
"""

import os
import shutil
import tempfile
from collections.abc import Iterable
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# (dataset, the column that identifies the person, the files below <landing>/<dataset>/)
DATASETS = (
    ("customers", "customer_id", "*.parquet"),
    ("meters", "customer_id", "*.parquet"),
    ("readings", "meter_id", "*/*.parquet"),
)


def _ids(dataset_column: str, customers: Iterable[str], meters: Iterable[str]) -> pa.Array:
    return pa.array(sorted(customers if dataset_column == "customer_id" else meters), pa.string())


def _files(root: Path, dataset: str, pattern: str) -> list[Path]:
    return sorted((root / dataset).glob(pattern))


def scan(root: Path, customers: Iterable[str], meters: Iterable[str]) -> dict[str, int]:
    """Rows per dataset that still belong to these customers (by customer or meter ID)."""
    customers, meters = list(customers), list(meters)
    found = {}
    for dataset, column, pattern in DATASETS:
        ids = _ids(column, customers, meters)
        found[f"landing/{dataset}"] = sum(
            pc.sum(pc.is_in(pq.read_table(file, columns=[column])[column], ids)).as_py() or 0
            for file in _files(root, dataset, pattern)
        )
    return found


def remove_rows(file: Path, column: str, ids: pa.Array, *, keep_mtime: bool = False) -> int:
    """Rewrite ``file`` without the rows whose ``column`` is in ``ids``; the rows removed.

    ``keep_mtime`` gives the new file the old one's access and modification times (the twin:
    its ``landing_sensor`` starts a run when a file's modification time moves on).
    """
    table = pq.read_table(file)
    keep = pc.invert(pc.is_in(table[column], ids))
    removed: int = table.num_rows - (pc.sum(keep).as_py() or 0)
    if removed:
        before = file.stat()
        with tempfile.TemporaryDirectory() as tmp:
            local = Path(tmp) / file.name
            pq.write_table(table.filter(keep), local)
            shutil.copyfile(local, file)
        if keep_mtime:
            os.utime(file, ns=(before.st_atime_ns, before.st_mtime_ns))
    return removed


def erase(
    root: Path, customers: Iterable[str], meters: Iterable[str], *, keep_mtime: bool = False
) -> dict[str, int]:
    """Remove these customers' rows from every landing file; rows removed per dataset."""
    customers, meters = list(customers), list(meters)
    removed = {}
    for dataset, column, pattern in DATASETS:
        ids = _ids(column, customers, meters)
        removed[f"landing/{dataset}"] = sum(
            remove_rows(file, column, ids, keep_mtime=keep_mtime)
            for file in _files(root, dataset, pattern)
        )
    return removed


def publish_erased(path: Path, customers: Iterable[str]) -> None:
    """Write the erased customer IDs, one per line, for the synthetic delivery to leave out."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{customer}\n" for customer in sorted(customers)))
