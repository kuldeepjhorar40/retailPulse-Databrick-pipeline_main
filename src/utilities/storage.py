"""Lakehouse read/write helper: one place that knows about Delta vs Parquet and folder layout."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.config import Settings
from src.utilities.logger import get_logger

log = get_logger("storage")


def spark_uri(p: Path) -> str:
    """Local paths -> file:///... URI (safe on Windows); Databricks /Volumes, /dbfs, dbfs: paths stay as-is."""
    sp = str(p)
    if sp.startswith(("/Volumes", "/dbfs", "dbfs:", "s3:", "abfss:", "gs:")):
        return sp
    return Path(p).resolve().as_uri()


class Lakehouse:
    def __init__(self, spark: SparkSession, settings: Settings, fmt: str):
        self.spark, self.settings, self.fmt = spark, settings, fmt

    def path(self, layer: str, name: str) -> str:
        return spark_uri(self.settings.lakehouse_dir / layer / name)

    def write(self, df: DataFrame, layer: str, name: str) -> int:
        """Idempotent full overwrite - re-running the pipeline never duplicates data."""
        w = df.coalesce(self.settings.write_partitions).write.format(self.fmt).mode("overwrite")
        if self.fmt == "delta":
            w = w.option("overwriteSchema", "true")
        w.save(self.path(layer, name))
        n = self.read(layer, name).count()
        log.info("wrote %s.%s (%s rows, %s)", layer, name, f"{n:,}", self.fmt)
        return n

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.read.format(self.fmt).load(self.path(layer, name))

    def exists(self, layer: str, name: str) -> bool:
        return (self.settings.lakehouse_dir / layer / name).exists()
