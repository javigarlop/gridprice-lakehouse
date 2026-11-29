"""Seeded random generators, one per stream of decisions."""

from __future__ import annotations

import zlib
from datetime import date

import numpy as np


def rng(seed: int, stream: str, *keys: int | date) -> np.random.Generator:
    """A generator for one stream of decisions, such as ("late", reading day).

    Seeded from the run's seed, the stream's name and the keys, so each decision can be made on
    its own: generating one day never depends on which other days were generated before.
    """
    parts = [seed, zlib.crc32(stream.encode())]
    parts += [key.toordinal() if isinstance(key, date) else key for key in keys]
    return np.random.default_rng(parts)


def faker_seed(generator: np.random.Generator) -> int:
    return int(generator.integers(2**31))
