"""Phase 1 tests: generator is deterministic, complete and injects known problems."""
import csv
import json

import pytest

from src.utilities.data_generator import generate_all

SMALL = dict(n_customers=300, n_products=200, n_orders=800, n_events=1500,
             n_incr_orders=100, n_late_orders=20, n_incr_events=200, n_new_customers=20,
             n_cdc_updates=30, n_cdc_deletes=5)


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    out = tmp_path_factory.mktemp("data")
    report = generate_all(out, seed=7, **SMALL)
    return out, report


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_all_files_created(generated):
    out, _ = generated
    for f in ["customers.csv", "products.csv", "orders.csv", "payments.csv", "deliveries.csv",
              "website_events.json", "_generation_report.json"]:
        assert (out / f).exists(), f
    for f in ["customers.csv", "orders.csv", "payments.csv", "deliveries.csv", "website_events.json", "orders_cdc.csv"]:
        assert (out / "incremental" / "batch_01" / f).exists(), f


def test_row_counts_include_duplicates(generated):
    out, _ = generated
    assert len(read_csv(out / "customers.csv")) > SMALL["n_customers"]
    assert len(read_csv(out / "orders.csv")) > SMALL["n_orders"]


def test_deterministic_for_same_seed(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate_all(a, seed=3, **SMALL)
    generate_all(b, seed=3, **SMALL)
    assert (a / "orders.csv").read_text() == (b / "orders.csv").read_text()
    assert (a / "website_events.json").read_text() == (b / "website_events.json").read_text()


def test_different_seed_changes_data(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    generate_all(a, seed=1, **SMALL)
    generate_all(b, seed=2, **SMALL)
    assert (a / "orders.csv").read_text() != (b / "orders.csv").read_text()


def test_injected_problems_are_really_in_files(generated):
    out, report = generated
    customers = read_csv(out / "customers.csv")
    ids = [r["customer_id"] for r in customers]
    assert len(ids) != len(set(ids)), "duplicate customers expected"
    assert any(r["email"] and "@" not in r["email"] for r in customers) or \
        any(r["email"] and r["email"].count("@") != 1 for r in customers)
    orders = read_csv(out / "orders.csv")
    assert any(r["total_amount"].startswith("-") for r in orders)
    assert any(r["customer_id"] == "" for r in orders)
    assert report["injected_issues_base_batch"]["orders.negative_amount"] > 0


def test_events_are_valid_jsonl_with_nested_device(generated):
    out, _ = generated
    first = json.loads((out / "website_events.json").read_text().splitlines()[0])
    assert {"event_id", "event_type", "event_ts", "device"} <= first.keys()
    assert {"type", "os"} <= first["device"].keys()


def test_payments_cover_failed_and_success(generated):
    out, _ = generated
    statuses = {r["payment_status"] for r in read_csv(out / "payments.csv")}
    assert {"SUCCESS", "FAILED", "REFUNDED"} <= statuses


def test_cdc_feed_has_updates_and_deletes(generated):
    out, _ = generated
    ops = {r["op_type"] for r in read_csv(out / "incremental" / "batch_01" / "orders_cdc.csv")}
    assert ops == {"U", "D"}


def test_late_arriving_orders_have_old_dates(generated):
    out, _ = generated
    rows = read_csv(out / "incremental" / "batch_01" / "orders.csv")
    old = [r for r in rows if r["order_date"][:4] == "2025" and r["order_date"][5:7] in ("03", "04", "05", "06")]
    assert len(old) >= 10
