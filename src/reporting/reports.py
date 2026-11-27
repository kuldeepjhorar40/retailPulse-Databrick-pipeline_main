"""REPORTS: CSV + Excel + PNG charts, all built from the Gold tables (and quality report) - no hard-coded values."""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # headless: no GUI needed (works in CI/Databricks)
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

from src.config import Settings  # noqa: E402
from src.utilities.logger import get_logger  # noqa: E402
from src.utilities.storage import Lakehouse  # noqa: E402

log = get_logger("reports")
INR = FuncFormatter(lambda v, _: f"{v / 1e5:,.1f}L")  # L = lakh (100,000 INR)
BLUE, ORANGE, GREEN, RED, GREY = "#2f6db5", "#e07b39", "#3a9d6e", "#c8493f", "#8a8f98"


def _save(fig, path: Path):
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)
    return path


def _pct(num, den):
    return (100 * num / den).where(den > 0).round(2)


# ---------- report datasets (pandas, derived from gold) ----------
def load_gold(lh: Lakehouse) -> dict[str, pd.DataFrame]:
    names = ["monthly_revenue", "product_performance", "customer_summary", "payment_analytics",
             "delivery_performance", "customer_retention", "order_trends"]
    return {n: lh.read("gold", n).toPandas() for n in names}


def build_datasets(g: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    mr = g["monthly_revenue"].drop(columns=["order_month"])
    top = g["product_performance"].head(20)

    cs = g["customer_summary"]
    seg = (cs.groupby("segment").agg(customers=("customer_id", "count"),
                                     buyers=("lifetime_value", lambda s: int((s > 0).sum())),
                                     total_revenue=("lifetime_value", "sum"),
                                     avg_lifetime_value=("lifetime_value", "mean"),
                                     repeat_customers=("is_repeat_customer", "sum")).reset_index())
    seg["repeat_rate_pct"] = _pct(seg["repeat_customers"], seg["buyers"])
    seg[["total_revenue", "avg_lifetime_value"]] = seg[["total_revenue", "avg_lifetime_value"]].round(2)
    state = (cs.groupby("state").agg(customers=("customer_id", "count"), revenue=("lifetime_value", "sum"))
               .round(2).sort_values("revenue", ascending=False).reset_index())

    pa = g["payment_analytics"]
    by_method = pa.groupby("payment_method")[["attempts", "successful", "failed", "pending", "refunded",
                                              "collected_amount", "failed_amount", "refunded_amount"]].sum().reset_index()
    by_method["success_rate_pct"] = _pct(by_method["successful"], by_method["attempts"])
    by_method["failure_rate_pct"] = _pct(by_method["failed"], by_method["attempts"])
    pay_month = pa.groupby("month")[["attempts", "successful", "failed"]].sum().reset_index()
    pay_month["success_rate_pct"] = _pct(pay_month["successful"], pay_month["attempts"])
    pay_month["failure_rate_pct"] = _pct(pay_month["failed"], pay_month["attempts"])

    dp = g["delivery_performance"].copy()
    for c in ("avg_delivery_days", "avg_delay_days"):          # averages must be weighted by completed deliveries
        dp[f"_w_{c}"] = dp[c].fillna(0) * dp["completed"]
    def roll(df):
        a = df[["deliveries", "completed", "in_transit", "returned", "late_deliveries", "on_time_deliveries",
                "_w_avg_delivery_days", "_w_avg_delay_days"]].sum()
        return pd.Series({"deliveries": a.deliveries, "completed": a.completed, "in_transit": a.in_transit,
                          "returned": a.returned, "late_deliveries": a.late_deliveries,
                          "on_time_deliveries": a.on_time_deliveries,
                          "avg_delivery_days": round(a._w_avg_delivery_days / a.completed, 2) if a.completed else None,
                          "avg_delay_days": round(a._w_avg_delay_days / a.completed, 2) if a.completed else None,
                          "on_time_pct": round(100 * a.on_time_deliveries / a.completed, 2) if a.completed else None})
    by_carrier = dp.groupby("carrier").apply(roll, include_groups=False).reset_index()
    del_month = dp.groupby("month").apply(roll, include_groups=False).reset_index()

    kpi = pd.DataFrame([
        ("Total revenue (INR)", round(mr["revenue"].sum(), 2)),
        ("Revenue-generating orders", int(mr["revenue_orders"].sum())),
        ("Total valid orders", int(mr["total_orders"].sum())),
        ("Average order value (INR)", round(mr["revenue"].sum() / mr["revenue_orders"].sum(), 2)),
        ("Customers", len(cs)), ("Customers with purchases", int((cs["lifetime_value"] > 0).sum())),
        ("Repeat customers", int(cs["is_repeat_customer"].sum())),
        ("Payment attempts", int(pa["attempts"].sum())),
        ("Payment success rate %", round(100 * pa["successful"].sum() / pa["attempts"].sum(), 2)),
        ("Delivery on-time rate %", round(100 * dp["on_time_deliveries"].sum() / dp["completed"].sum(), 2)),
    ], columns=["metric", "value"])

    return {"kpi_summary": kpi, "monthly_revenue": mr, "top_products": top,
            "customer_analysis": cs, "customer_segments": seg, "customer_by_state": state,
            "payment_analysis": by_method, "payment_monthly": pay_month,
            "delivery_performance": by_carrier, "delivery_monthly": del_month,
            "customer_retention": g["customer_retention"], "order_trends": g["order_trends"]}


# ---------- charts ----------
def chart_monthly_revenue(d, path):
    mr = d["monthly_revenue"]
    fig, ax = plt.subplots(figsize=(11, 5))
    ax.bar(mr["month"], mr["revenue"], color=BLUE, label="Revenue")
    ax.yaxis.set_major_formatter(INR)
    ax.set_ylabel("Revenue (INR, L = lakh)")
    ax.set_title("Monthly Revenue (Delivered + Shipped orders)")
    ax.tick_params(axis="x", rotation=45)
    ax2 = ax.twinx()
    ax2.plot(mr["month"], mr["revenue_orders"], color=ORANGE, marker="o", label="Orders")
    ax2.set_ylabel("Revenue orders")
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper left")
    return _save(fig, path)


def chart_top_products(d, path):
    t = d["top_products"].head(10).iloc[::-1]
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.barh(t["product_name"], t["revenue"], color=GREEN)
    ax.xaxis.set_major_formatter(INR)
    ax.set_xlabel("Revenue (INR, L = lakh)")
    ax.set_title("Top 10 Products by Revenue")
    for y, (rev, cat) in enumerate(zip(t["revenue"], t["category"])):
        ax.text(rev, y, f" {cat}", va="center", fontsize=8, color=GREY)
    return _save(fig, path)


def chart_customers(d, path):
    cs, seg, st = d["customer_analysis"], d["customer_segments"], d["customer_by_state"]
    fig, axes = plt.subplots(2, 2, figsize=(13, 9))
    top = cs.head(10).iloc[::-1]
    axes[0, 0].barh(top["customer_id"], top["lifetime_value"], color=BLUE)
    axes[0, 0].xaxis.set_major_formatter(INR); axes[0, 0].set_title("Top 10 Customers by Lifetime Value")
    axes[0, 1].bar(seg["segment"], seg["total_revenue"], color=ORANGE)
    axes[0, 1].yaxis.set_major_formatter(INR); axes[0, 1].set_title("Revenue by Customer Segment")
    s = st.head(8).iloc[::-1]
    axes[1, 0].barh(s["state"], s["revenue"], color=GREEN)
    axes[1, 0].xaxis.set_major_formatter(INR); axes[1, 0].set_title("Top States by Revenue")
    buyers = cs[cs["lifetime_value"] > 0]
    rep = int(buyers["is_repeat_customer"].sum())
    axes[1, 1].pie([rep, len(buyers) - rep], labels=["Repeat (2+ orders)", "One-time"], autopct="%1.1f%%",
                   colors=[BLUE, GREY]); axes[1, 1].set_title("Repeat vs One-time Customers")
    fig.suptitle("Customer Analysis", fontsize=14)
    return _save(fig, path)


def chart_payments(d, path):
    m, pm = d["payment_analysis"].sort_values("success_rate_pct"), d["payment_monthly"]
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    x = range(len(m))
    axes[0].bar([i - 0.2 for i in x], m["success_rate_pct"], 0.4, color=GREEN, label="Success %")
    axes[0].bar([i + 0.2 for i in x], m["failure_rate_pct"], 0.4, color=RED, label="Failure %")
    axes[0].set_xticks(list(x)); axes[0].set_xticklabels(m["payment_method"], rotation=20)
    axes[0].set_title("Payment Success vs Failure by Method"); axes[0].legend(); axes[0].set_ylabel("% of attempts")
    axes[1].plot(pm["month"], pm["failure_rate_pct"], color=RED, marker="o")
    axes[1].set_title("Monthly Payment Failure Rate"); axes[1].set_ylabel("% failed")
    axes[1].tick_params(axis="x", rotation=45)
    return _save(fig, path)


def chart_delivery(d, path):
    c, m = d["delivery_performance"], d["delivery_monthly"]
    fig, axes = plt.subplots(1, 3, figsize=(16, 5))
    axes[0].bar(c["carrier"], c["avg_delivery_days"], color=BLUE); axes[0].set_title("Avg Delivery Days by Carrier")
    axes[0].tick_params(axis="x", rotation=25)
    axes[1].bar(c["carrier"], c["on_time_pct"], color=GREEN); axes[1].set_title("On-time Delivery % by Carrier")
    axes[1].tick_params(axis="x", rotation=25); axes[1].set_ylim(0, 100)
    axes[2].plot(m["month"], m["on_time_pct"], color=ORANGE, marker="o"); axes[2].set_title("Monthly On-time %")
    axes[2].tick_params(axis="x", rotation=45); axes[2].set_ylim(0, 100)
    return _save(fig, path)


CHARTS = {"monthly_revenue.png": chart_monthly_revenue, "top_products.png": chart_top_products,
          "customer_analysis.png": chart_customers, "payment_analysis.png": chart_payments,
          "delivery_performance.png": chart_delivery}


# ---------- Excel ----------
def write_excel(d: dict[str, pd.DataFrame], quality: pd.DataFrame | None, charts: list[Path], path: Path):
    from openpyxl.drawing.image import Image
    from openpyxl.styles import Font, PatternFill
    sheets = {"KPI Summary": d["kpi_summary"], "Monthly Revenue": d["monthly_revenue"], "Top Products": d["top_products"],
              "Customer Segments": d["customer_segments"], "Top Customers": d["customer_analysis"].head(100),
              "Revenue by State": d["customer_by_state"], "Payment Analysis": d["payment_analysis"],
              "Payment Monthly": d["payment_monthly"], "Delivery by Carrier": d["delivery_performance"],
              "Delivery Monthly": d["delivery_monthly"], "Retention Cohorts": d["customer_retention"]}
    if quality is not None:
        sheets["Data Quality"] = quality
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        for name, df in sheets.items():
            df.to_excel(xw, sheet_name=name, index=False)
            ws = xw.sheets[name]
            for cell in ws[1]:
                cell.font = Font(bold=True, color="FFFFFF"); cell.fill = PatternFill("solid", fgColor="2F6DB5")
            for col in ws.columns:
                width = max(len(str(c.value)) if c.value is not None else 0 for c in col[:200])
                ws.column_dimensions[col[0].column_letter].width = min(max(width + 2, 10), 40)
            ws.freeze_panes = "A2"
        ws = xw.book.create_sheet("Charts")
        row = 1
        for png in charts:
            img = Image(str(png)); ratio = 760 / img.width
            img.width, img.height = 760, int(img.height * ratio)
            ws.add_image(img, f"A{row}"); row += int(img.height / 20) + 3


def generate_reports(lh: Lakehouse, settings: Settings) -> dict[str, list[str]]:
    rep = settings.reports_dir
    (rep / "csv").mkdir(parents=True, exist_ok=True)
    (rep / "charts").mkdir(parents=True, exist_ok=True)
    d = build_datasets(load_gold(lh))

    csvs = []
    for name, df in d.items():
        p = rep / "csv" / f"{name}.csv"; df.to_csv(p, index=False); csvs.append(str(p))
    charts = [fn(d, rep / "charts" / name) for name, fn in CHARTS.items()]
    q = settings.quality_dir / "quality_summary.csv"
    xlsx = rep / "retailpulse_report.xlsx"
    write_excel(d, pd.read_csv(q) if q.exists() else None, charts, xlsx)
    log.info("Reports written: %d CSV, %d charts, 1 Excel workbook -> %s", len(csvs), len(charts), rep)
    return {"csv": csvs, "charts": [str(c) for c in charts], "excel": [str(xlsx)]}
