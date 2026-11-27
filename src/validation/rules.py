"""Reusable building blocks for Silver cleaning: safe parsing, rule evaluation, de-duplication,
foreign-key checks and the rejected-records format.

Parsing uses `try_cast` / `try_to_timestamp` so a bad value becomes NULL (and then a *rejected record*)
instead of crashing - this behaves the same with ANSI mode on (Databricks) or off (local Spark).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

EMAIL_REGEX = r"^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$"
META_COLS = ["_source_file", "_ingestion_ts", "_batch_id"]


def clean_str(c: str) -> Column:
    """Trim; empty string -> NULL."""
    return F.when(F.trim(F.col(c)) == "", F.lit(None)).otherwise(F.trim(F.col(c)))


def parse_num(c: str, dtype: str = "double") -> Column:
    return F.expr(f"try_cast(nullif(trim(`{c}`), '') as {dtype})")


def parse_date(c: str) -> Column:
    """Accepts ISO (2024-03-15) and day-first (15/03/2024); anything else -> NULL."""
    return F.coalesce(F.expr(f"cast(try_to_timestamp(trim(`{c}`), 'yyyy-MM-dd') as date)"),
                      F.expr(f"cast(try_to_timestamp(trim(`{c}`), 'dd/MM/yyyy') as date)"))


def parse_ts(c: str) -> Column:
    return F.coalesce(F.expr(f"try_to_timestamp(trim(`{c}`), 'yyyy-MM-dd HH:mm:ss')"),
                      F.expr(f"try_to_timestamp(trim(`{c}`), 'dd/MM/yyyy HH:mm')"))


def with_raw(df: DataFrame) -> DataFrame:
    """Keep an untouched copy of the Bronze row so rejected records show exactly what arrived."""
    return df.withColumn("_raw", F.struct(*[F.col(c) for c in df.columns]))


def apply_rules(df: DataFrame, key: str, rules: list[tuple[str, Column]]) -> DataFrame:
    """Add `_reject_reason` = first failing rule. Duplicate keys (2nd+ copy) are flagged first;
    NULL keys are never treated as duplicates of each other."""
    w = Window.partitionBy(F.col(key)).orderBy(F.to_json(F.col("_raw")))
    df = df.withColumn("_rank", F.when(F.col(key).isNull(), F.lit(1)).otherwise(F.row_number().over(w)))
    reason = F.coalesce(F.when(F.col("_rank") > 1, F.lit("DUPLICATE_KEY")),
                        *[F.when(cond, F.lit(r)) for r, cond in rules])
    return df.withColumn("_reject_reason", reason)


def to_rejected(df: DataFrame, table: str) -> DataFrame:
    return df.select(F.lit(table).alias("table_name"),
                     F.col("_reject_reason").alias("reject_reason"),
                     F.to_json(F.col("_raw")).alias("raw_record"),
                     F.current_timestamp().alias("rejected_at"))


def finalize(df: DataFrame, table: str, fks: list[tuple[str, DataFrame, str, str]] = ()):
    """Split into (clean, rejected). `fks` = (fk_col, parent_df, parent_key, reason) foreign-key checks."""
    valid = df.filter(F.col("_reject_reason").isNull())
    rejected = [to_rejected(df.filter(F.col("_reject_reason").isNotNull()), table)]
    for fk_col, parent, pkey, reason in fks:
        parents = parent.select(F.col(pkey).alias("_pk")).distinct()
        joined = valid.join(F.broadcast(parents), valid[fk_col] == parents["_pk"], "left")  # small dimension -> broadcast
        bad = joined.filter(F.col("_pk").isNull()).withColumn("_reject_reason", F.lit(reason))
        rejected.append(to_rejected(bad, table))
        valid = joined.filter(F.col("_pk").isNotNull()).drop("_pk")
    rej = rejected[0]
    for r in rejected[1:]:
        rej = rej.unionByName(r)
    return valid, rej
