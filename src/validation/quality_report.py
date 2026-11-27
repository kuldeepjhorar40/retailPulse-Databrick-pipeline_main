"""Data-quality report: row reconciliation, reject reasons, corrections and null counts.
Written to output/quality/ as JSON + CSV, computed from the real Bronze/Silver/rejected tables."""
from __future__ import annotations

import json

import pandas as pd
from pyspark.sql import functions as F

from src.config import TABLES, Settings
from src.utilities.logger import get_logger
from src.utilities.storage import Lakehouse

log = get_logger("quality")


def build_quality_report(lh: Lakehouse, settings: Settings) -> dict:
    out = settings.quality_dir
    out.mkdir(parents=True, exist_ok=True)
    rejected = lh.read("silver", "rejected_records")
    rej_counts = {r["table_name"]: r["count"] for r in rejected.groupBy("table_name").count().collect()}

    rows, null_counts = [], {}
    for t in TABLES:
        b, s = lh.read("bronze", t).count(), lh.read("silver", t)
        sc, rc = s.count(), rej_counts.get(t, 0)
        rows.append({"table": t, "bronze_rows": b, "silver_rows": sc, "rejected_rows": rc,
                     "reject_rate_pct": round(100 * rc / b, 2) if b else 0.0, "reconciled": b == sc + rc})
        nulls = s.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in s.columns
                          if not c.startswith("_")]).first().asDict()
        null_counts[t] = {k: int(v) for k, v in nulls.items() if v}

    reasons = (rejected.groupBy("table_name", "reject_reason").count()
               .orderBy("table_name", F.desc("count")).toPandas())
    email = {r["email_status"]: r["count"] for r in lh.read("silver", "customers").groupBy("email_status").count().collect()}

    summary = pd.DataFrame(rows)
    summary.to_csv(out / "quality_summary.csv", index=False)
    reasons.to_csv(out / "reject_reasons.csv", index=False)
    rejected.toPandas().to_csv(out / "rejected_records.csv", index=False)
    report = {"tables": rows, "all_tables_reconciled": bool(summary["reconciled"].all()),
              "reject_reasons": reasons.to_dict("records"), "customer_email_status": email,
              "silver_null_counts": null_counts,
              "notes": ["bronze_rows = silver_rows + rejected_rows for every table (nothing silently dropped).",
                        "Invalid/missing customer emails are NULLed and flagged (email_status), not rejected.",
                        "*_NOT_IN_SILVER rejects are foreign-key failures, including cascades from upstream rejects."]}
    (out / "quality_report.json").write_text(json.dumps(report, indent=2, default=str))
    log.info("Quality report written | all reconciled: %s", report["all_tables_reconciled"])
    return report
