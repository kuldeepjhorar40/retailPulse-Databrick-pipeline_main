"""BRONZE layer: land raw files as-is (all strings) + lineage columns. No cleaning here."""
from __future__ import annotations

import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import TABLES, Settings
from src.ingestion.schemas import EVENTS_SCHEMA, csv_schema
from src.utilities.logger import get_logger
from src.utilities.storage import Lakehouse, spark_uri

log = get_logger("bronze")


def read_raw(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    ext = "json" if table == "website_events" else "csv"
    f = settings.data_dir / f"{table}.{ext}"
    if not f.exists():
        raise FileNotFoundError(f"Raw file not found: {f}. Run: python src/utilities/data_generator.py")
    if ext == "csv":
        return spark.read.schema(csv_schema(table)).option("header", True).option("mode", "PERMISSIVE").csv(spark_uri(f))
    return spark.read.schema(EVENTS_SCHEMA).json(spark_uri(f))  # JSON Lines, nested `device` struct


def add_lineage(df: DataFrame, batch_id: str) -> DataFrame:
    """Audit columns: when it was loaded, from which file, in which pipeline run."""
    return (df.withColumn("_source_file", F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1))
              .withColumn("_ingestion_ts", F.current_timestamp())
              .withColumn("_batch_id", F.lit(batch_id)))


def run_bronze(spark: SparkSession, lh: Lakehouse, settings: Settings, batch_id: str | None = None) -> dict[str, int]:
    batch_id = batch_id or uuid.uuid4().hex[:8]
    counts = {}
    for table in TABLES:
        raw = read_raw(spark, settings, table)
        # `_metadata` is a hidden column - it must be selected explicitly before other transformations
        df = add_lineage(raw.select("*", "_metadata"), batch_id).drop("_metadata")
        counts[table] = lh.write(df, "bronze", table)
    log.info("Bronze complete (batch %s): %s", batch_id, counts)
    return counts
