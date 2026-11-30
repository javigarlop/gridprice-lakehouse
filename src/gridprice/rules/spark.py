"""Apply rules to a DataFrame: the part of quarantine that is the same on both targets."""

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from gridprice.rules import Rule

REJECTIONS = "_rejections"


def with_rejections(df: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """Add ``_rejections``: the names of the rules each row breaks, in file order (or empty)."""
    broken = [F.when(~F.expr(rule.condition), F.lit(rule.name)) for rule in rules]
    names = F.filter(F.array(*broken), lambda name: name.isNotNull())
    return df.withColumn(REJECTIONS, names)


def passed() -> Column:
    return F.size(F.col(REJECTIONS)) == 0


def rejected() -> Column:
    return F.size(F.col(REJECTIONS)) > 0
