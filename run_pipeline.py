"""RetailPulse - one-command pipeline:  Bronze -> Silver -> Gold -> Reports.

    python run_pipeline.py                      # everything, auto storage format (Delta if usable, else Parquet)
    python run_pipeline.py --format parquet     # force Parquet
    python run_pipeline.py --stages bronze,silver
    python run_pipeline.py --generate           # (re)generate the synthetic datasets first
All outputs go to ./output (lakehouse tables, reports, quality report, logs, run_summary.json).
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
import traceback
import uuid
from datetime import datetime, timezone

from src.config import Settings
from src.utilities.logger import get_logger, setup_logging

STAGES = ["bronze", "silver", "gold", "reports"]


def run(settings: Settings, stages=STAGES, spark=None, fmt=None, clean=False) -> dict:
    """Run the pipeline. Pass an existing `spark`/`fmt` (tests, Databricks) or let it create one."""
    from src.utilities.spark_session import get_spark
    from src.utilities.storage import Lakehouse

    log = get_logger("pipeline")
    summary = {"started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "stages": {}, "status": "running"}
    t_all = time.time()
    try:
        if clean:
        # Do not delete logs because the logger has an open file handle.
            for sub in ("lakehouse", "reports", "quality"):
                shutil.rmtree(settings.output_dir / sub, ignore_errors=True)

            (settings.output_dir / "run_summary.json").unlink(missing_ok=True)

            log.info("Cleaned previous results in %s", settings.output_dir)
            
        if spark is None:
            spark, fmt = get_spark(settings)
        lh = Lakehouse(spark, settings, fmt)
        summary["storage_format"] = fmt
        batch_id = uuid.uuid4().hex[:8]

        def stage(name, fn):
            if name not in stages:
                return None
            t = time.time()
            log.info("=== %s ===", name.upper())
            try:
                result = fn()
            except Exception:
                summary["stages"][name] = {"status": "failed"}
                raise
            summary["stages"][name] = {"status": "ok", "seconds": round(time.time() - t, 1)}
            return result

        from src.ingestion.bronze import run_bronze
        from src.reporting.reports import generate_reports
        from src.transformations.gold import run_gold
        from src.transformations.silver import run_silver
        from src.validation.quality_report import build_quality_report

        b = stage("bronze", lambda: run_bronze(spark, lh, settings, batch_id))
        if b is not None:
            summary["stages"]["bronze"]["rows"] = b
        stage("silver", lambda: run_silver(spark, lh, settings))
        if "silver" in stages:
            q = build_quality_report(lh, settings)
            summary["stages"]["silver"]["quality"] = {"all_reconciled": q["all_tables_reconciled"], "tables": q["tables"]}
            if not q["all_tables_reconciled"]:
                raise RuntimeError("Row reconciliation failed: bronze != silver + rejected (see quality_report.json)")
        g = stage("gold", lambda: run_gold(spark, lh, settings))
        if g is not None:
            summary["stages"]["gold"]["rows"] = g
        r = stage("reports", lambda: generate_reports(lh, settings))
        if r is not None:
            summary["stages"]["reports"]["files"] = {k: len(v) for k, v in r.items()}
        summary["status"] = "success"
    except Exception as exc:
        summary["status"] = "failed"
        summary["error"] = f"{type(exc).__name__}: {exc}"
        log.error("Pipeline failed: %s", exc)
        log.debug(traceback.format_exc())
        hint = str(exc)
        if "winutils" in hint or "NativeIO" in hint or "HADOOP_HOME" in hint:
            log.error("Windows fix: run  powershell -ExecutionPolicy Bypass -File scripts/setup_windows.ps1  then retry.")
        raise
    finally:
        summary["total_seconds"] = round(time.time() - t_all, 1)
        settings.output_dir.mkdir(parents=True, exist_ok=True)
        (settings.output_dir / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    log.info("Pipeline finished in %.1fs | outputs: %s", summary["total_seconds"], settings.output_dir)
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Run the RetailPulse Bronze/Silver/Gold/Reports pipeline")
    ap.add_argument("--data-dir", help="folder with the six raw datasets (default: ./datasets)")
    ap.add_argument("--output-dir", help="where everything is written (default: ./output)")
    ap.add_argument("--format", choices=["auto", "delta", "parquet"], default=None)
    ap.add_argument("--stages", default=",".join(STAGES), help="comma list of: bronze,silver,gold,reports")
    ap.add_argument("--as-of-date", help="last valid business date (default 2025-06-30)")
    ap.add_argument("--clean", action="store_true", help="delete the output folder first")
    ap.add_argument("--generate", action="store_true", help="regenerate synthetic datasets (seed 42) before running")
    a = ap.parse_args(argv)

    settings = Settings.from_env(data_dir=a.data_dir, output_dir=a.output_dir, storage_format=a.format,
                                 as_of_date=a.as_of_date)
    stages = [s.strip() for s in a.stages.split(",") if s.strip()]
    bad = [s for s in stages if s not in STAGES]
    if bad:
        print(f"Unknown stage(s): {bad}. Choose from {STAGES}")
        return 2
    setup_logging(settings.logs_dir)
    if a.generate:
        from src.utilities.data_generator import generate_all
        generate_all(settings.data_dir, seed=42)
    try:
        run(settings, stages, clean=a.clean)
    except Exception:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
