"""Inspect the runtime: Python, Java, PySpark, Delta, Databricks detection, Spark smoke test.

Works on a laptop, in CI, and inside a Databricks notebook. Never assumes paid features.
Usage: python src/utilities/env_check.py
"""
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

DELTA_PROBE = """
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
import tempfile, os
b = (SparkSession.builder.master("local[1]").appName("delta_probe")
     .config("spark.ui.enabled", "false")
     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(b).getOrCreate()
p = os.path.join(tempfile.mkdtemp(), "t")
spark.range(3).write.format("delta").save(p)
print("DELTA_OK", spark.read.format("delta").load(p).count())
"""


def line(label, value):
    print(f"  {label:<26}{value}")


def main():
    on_db = "DATABRICKS_RUNTIME_VERSION" in os.environ
    print("ENVIRONMENT")
    line("Python", sys.version.split()[0])
    line("OS", platform.platform())
    line("CPU cores", os.cpu_count())
    java = shutil.which("java")
    line("Java", java or "NOT FOUND (PySpark needs Java 8/11/17/21)")
    line("Databricks runtime", os.environ.get("DATABRICKS_RUNTIME_VERSION", "no (local mode)"))

    try:
        import pyspark
        line("PySpark", pyspark.__version__)
    except ImportError:
        line("PySpark", "NOT INSTALLED -> pip install -r requirements.txt")
        return 1
    try:
        import delta  # noqa: F401
        line("delta-spark (python pkg)", "installed")
    except ImportError:
        line("delta-spark (python pkg)", "not installed (fine on Databricks)")

    delta_status = "built into Databricks Runtime" if on_db else None
    if not on_db:
        try:
            r = subprocess.run([sys.executable, "-c", DELTA_PROBE], capture_output=True, text=True, timeout=180)
            if "DELTA_OK" in r.stdout:
                delta_status = "WORKS locally (Delta read/write verified)"
            else:
                delta_status = "NOT usable locally (jar download failed - likely no internet to Maven)"
        except subprocess.TimeoutExpired:
            delta_status = "NOT usable locally (timed out resolving Delta jars)"
    line("Delta Lake", delta_status)

    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").appName("env_check")
             .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    line("Spark smoke test", f"range(5).count() = {spark.range(5).count()}")

    ds = Path(__file__).resolve().parents[2] / "datasets"
    if (ds / "orders.csv").exists():
        n = spark.read.option("header", True).csv(str(ds / "orders.csv")).count()
        e = spark.read.json(str(ds / "website_events.json")).count()
        line("Read orders.csv", f"{n:,} rows")
        line("Read website_events.json", f"{e:,} rows")
    else:
        line("Datasets", "not found - run data_generator.py first")
    spark.stop()

    print("\nDATABRICKS FREE EDITION NOTES (verify in your workspace; features change)")
    print("  - Serverless compute only; no custom clusters; some Spark configs/RDD APIs are restricted.")
    print("  - Unity Catalog, Auto Loader, Structured Streaming, Jobs: availability varies by edition -")
    print("    each later phase includes a local/free fallback where a feature may be missing.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
