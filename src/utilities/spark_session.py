"""Create a SparkSession that works on a laptop AND on Databricks.

* Databricks: reuse the existing session; Delta is built in.
* Local: Delta Lake if its JARs are usable (needs internet to Maven on first run), otherwise Parquet.
"""
from __future__ import annotations

import os
import re
import shutil
import socket
import subprocess
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import Settings
from src.utilities.logger import get_logger

log = get_logger("spark")
SUPPORTED_JAVA = (8, 11, 17, 21)
DELTA_JAR = "io.delta_delta-spark_2.12-3.2.0.jar"


def java_major() -> int | None:
    java = shutil.which("java")
    if not java:
        return None
    out = subprocess.run([java, "-version"], capture_output=True, text=True)
    m = re.search(r'version "(\d+)', out.stderr + out.stdout)
    return int(m.group(1)) if m else None


def _check_environment():
    major = java_major()
    if major is None:
        raise RuntimeError("Java not found. Install JDK 17 (or 21) and make sure `java -version` works.")
    if major not in SUPPORTED_JAVA:
        log.warning("Java %s detected; Spark 3.5 supports 8/11/17/21.", major)
        if major > 21:
            raise RuntimeError(
                f"Java {major} is not supported by Spark 3.5 (you will get 'getSubject is not supported'). "
                "Install JDK 17 and set JAVA_HOME to it.")
    if os.name == "nt":
        home = os.environ.get("HADOOP_HOME")
        local = Path(__file__).resolve().parents[2] / ".hadoop"
        if not home and (local / "bin" / "winutils.exe").exists():
            home = str(local)
            os.environ["HADOOP_HOME"] = home
        if home:
            hbin = Path(home) / "bin"
            if not (hbin / "hadoop.dll").exists():
                log.warning("hadoop.dll missing in %s - run scripts/setup_windows.ps1", hbin)
            if str(hbin).lower() not in os.environ["PATH"].lower():
                # hadoop.dll must be on PATH for Windows NativeIO.
                os.environ["PATH"] = str(hbin) + os.pathsep + os.environ["PATH"]
        else:
            log.warning("Windows: HADOOP_HOME not set. Run scripts/setup_windows.ps1")


def _delta_usable() -> bool:
    try:
        import delta  # noqa: F401
    except ImportError:
        return False
    if (Path.home() / ".ivy2" / "jars" / DELTA_JAR).exists():
        return True
    try:
        socket.create_connection(("repo1.maven.org", 443), timeout=3).close()
        return True
    except OSError:
        return False


def _builder(settings: Settings, delta: bool):
    b = (SparkSession.builder.master(f"local[{os.environ.get('RETAILPULSE_CORES', '4')}]").appName("RetailPulse")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", str(settings.shuffle_partitions))
         .config("spark.default.parallelism", str(settings.shuffle_partitions))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # bad dates -> null instead of exception
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g")))
    if delta:
        from delta import configure_spark_with_delta_pip
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
        return configure_spark_with_delta_pip(b)
    return b


def get_spark(settings: Settings) -> tuple[SparkSession, str]:
    """Return (spark, storage_format) where storage_format is 'delta' or 'parquet'."""
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        log.info("Databricks runtime detected - using the existing session with Delta.")
        return SparkSession.builder.getOrCreate(), "delta"

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    _check_environment()
    want = settings.storage_format.lower()

    spark = None
    if want in ("auto", "delta"):
        if _delta_usable():
            try:
                spark = _builder(settings, delta=True).getOrCreate()
                fmt = "delta"
            except Exception as exc:  # jar download/ivy problems
                if want == "delta":
                    raise
                log.warning("Delta session failed (%s). Falling back to Parquet.", str(exc)[:120])
        elif want == "delta":
            raise RuntimeError("Delta requested but unusable: install delta-spark and allow access to repo1.maven.org.")
        else:
            log.warning("Delta JARs not reachable (offline?) - using Parquet. Same architecture, no ACID/time travel.")
    if spark is None:
        spark, fmt = _builder(settings, delta=False).getOrCreate(), "parquet"
    spark.sparkContext.setLogLevel("ERROR")
    log.info("Spark %s started | storage format: %s", spark.version, fmt)
    return spark, fmt
