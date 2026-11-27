"""End-to-end: generate small data -> run Bronze/Silver/Gold/Reports -> verify real outputs."""
import json

import pytest

from run_pipeline import STAGES, main, run
from src.config import TABLES, Settings
from src.utilities.data_generator import generate_all
from src.utilities.storage import Lakehouse

SMALL = dict(n_customers=250, n_products=150, n_orders=700, n_events=900, n_incr_orders=20, n_late_orders=5,
             n_incr_events=50, n_new_customers=5, n_cdc_updates=10, n_cdc_deletes=3)


@pytest.fixture(scope="module")
def ran(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    data = root / "datasets"
    generate_all(data, seed=11, **SMALL)
    settings = Settings(data_dir=data, output_dir=root / "output", storage_format="parquet")
    summary = run(settings, STAGES, spark=spark, fmt="parquet")
    return settings, summary, Lakehouse(spark, settings, "parquet")


def test_pipeline_succeeds_and_writes_summary(ran):
    settings, summary, _ = ran
    assert summary["status"] == "success"
    on_disk = json.loads((settings.output_dir / "run_summary.json").read_text())
    assert on_disk["status"] == "success" and set(on_disk["stages"]) == set(STAGES)


def test_every_row_is_accounted_for(ran):
    _, summary, lh = ran
    assert summary["stages"]["silver"]["quality"]["all_reconciled"] is True
    for t in TABLES:
        bronze, silver = lh.read("bronze", t).count(), lh.read("silver", t).count()
        rejected = lh.read("silver", "rejected_records").filter(f"table_name = '{t}'").count()
        assert bronze == silver + rejected, t
    assert lh.read("silver", "rejected_records").count() > 0          # bad data really was captured, not dropped


def test_silver_has_no_duplicates_or_invalid_values(ran):
    _, _, lh = ran
    for t, key in [("customers", "customer_id"), ("orders", "order_id"), ("payments", "payment_id"),
                   ("deliveries", "delivery_id"), ("products", "product_id"), ("website_events", "event_id")]:
        df = lh.read("silver", t)
        assert df.count() == df.select(key).distinct().count(), f"duplicate keys in silver.{t}"
    assert lh.read("silver", "orders").filter("total_amount <= 0 OR order_date IS NULL").count() == 0
    assert lh.read("silver", "payments").filter("payment_status NOT IN ('SUCCESS','FAILED','PENDING','REFUNDED')").count() == 0
    # foreign keys hold
    o, c = lh.read("silver", "orders"), lh.read("silver", "customers")
    assert o.join(c, "customer_id", "left_anti").count() == 0


def test_gold_totals_match_silver(ran):
    _, _, lh = ran
    gold_rev = lh.read("gold", "monthly_revenue").agg({"revenue": "sum"}).first()[0]
    silver_rev = lh.read("silver", "orders").filter("is_revenue_order").agg({"total_amount": "sum"}).first()[0]
    assert gold_rev == pytest.approx(silver_rev, abs=0.01)


def test_report_files_exist_and_are_valid(ran):
    settings, _, _ = ran
    rep = settings.reports_dir
    for name in ["monthly_revenue", "top_products", "customer_analysis", "payment_analysis", "delivery_performance"]:
        assert (rep / "csv" / f"{name}.csv").stat().st_size > 50
    for png in ["monthly_revenue", "top_products", "customer_analysis", "payment_analysis", "delivery_performance"]:
        assert (rep / "charts" / f"{png}.png").read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
    from openpyxl import load_workbook
    wb = load_workbook(rep / "retailpulse_report.xlsx")
    assert {"Monthly Revenue", "Top Products", "Payment Analysis", "Delivery by Carrier", "Charts"} <= set(wb.sheetnames)
    assert wb["Monthly Revenue"].max_row > 2
    for f in ["quality_report.json", "quality_summary.csv", "rejected_records.csv"]:
        assert (settings.quality_dir / f).exists()


def test_rerun_is_idempotent(ran, spark):
    settings, _, lh = ran
    before = {t: lh.read("silver", t).count() for t in TABLES}
    run(settings, ["bronze", "silver"], spark=spark, fmt="parquet")     # same input again
    assert {t: lh.read("silver", t).count() for t in TABLES} == before   # overwrite, never append duplicates


def test_missing_input_fails_cleanly(spark, tmp_path):
    settings = Settings(data_dir=tmp_path / "nope", output_dir=tmp_path / "out", storage_format="parquet")
    with pytest.raises(FileNotFoundError, match="Raw file not found"):
        run(settings, ["bronze"], spark=spark, fmt="parquet")
    s = json.loads((settings.output_dir / "run_summary.json").read_text())
    assert s["status"] == "failed" and "Raw file not found" in s["error"]


def test_cli_rejects_unknown_stage():
    assert main(["--stages", "bronze,teleport"]) == 2
