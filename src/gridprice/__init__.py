"""Governed lakehouse joining ENTSO-E day-ahead prices with synthetic smart-meter data."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("gridprice-lakehouse")
except PackageNotFoundError:
    # Pipelines import the package from source (src/ on sys.path), not installed: the twin's
    # spark-pipelines and the Databricks pipeline's root_path.
    __version__ = "0+source"
