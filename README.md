# RetailPulse – E-Commerce Data Engineering Pipeline

An end-to-end **Medallion Architecture (Bronze → Silver → Gold)** data engineering project built using **PySpark, Spark SQL and Delta Lake**.

Processes six messy e-commerce datasets, performs data cleaning and validation, preserves rejected records, generates business-ready analytical tables and exports CSV, Excel and visualization reports.

- Runs locally in VS Code without a Databricks account.
- Supports Delta Lake with Parquet fallback.
- Databricks-compatible architecture.
- One-command pipeline execution.

## 1. Architecture

```mermaid
flowchart LR
    A[Raw Data<br/>6 Datasets] --> B[BRONZE<br/>Raw Ingestion]
    B --> C[SILVER<br/>Cleaning & Validation]
    C --> R[Rejected Records]
    C --> D[GOLD<br/>7 Analytics Tables]
    D --> E[Reports<br/>CSV / Excel / PNG]
    C --> Q[Data Quality<br/>Reconciliation]
```

| Layer | Function |
|---|---|
| Bronze | Raw ingestion, metadata and lineage |
| Silver | Data cleaning, type conversion, deduplication and validation |
| Rejected Records | Stores invalid records with rejection reasons |
| Gold | Seven business analytics tables |
| Reports | CSV, Excel workbook and PNG charts |

## 2. Technology Stack

- **Language:** Python
- **Processing:** Apache Spark, PySpark, Spark SQL
- **Storage:** Delta Lake, Parquet
- **Libraries:** Pandas, NumPy, Matplotlib, OpenPyXL
- **Testing:** Pytest
- **Environment:** VS Code, Python Virtual Environment, Java 17

## 3. Project Structure

```text
RetailPulse/
├── datasets/                  # Six raw datasets
├── src/
│   ├── ingestion/             # Bronze ingestion
│   ├── transformations/       # Silver and Gold
│   ├── validation/            # Data quality checks
│   ├── reporting/             # CSV, Excel, charts
│   └── utilities/             # Spark, storage, logging
├── tests/                     # Automated tests
├── scripts/                   # Windows setup
├── output/
│   ├── lakehouse/             # Bronze, Silver, Gold
│   ├── reports/               # CSV, Excel, PNG
│   ├── quality/               # Quality reports
│   └── logs/                  # Execution logs
├── requirements.txt
└── run_pipeline.py
```

## 4. How to Run – 6 Steps

**Step 1: Clone the repository**

```powershell
git clone https://github.com/kuldeepjhorar40/retailPulse-Databrick-pipeline.git
cd retailPulse-Databrick-pipeline
```

**Step 2: Create and activate virtual environment**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**Step 3: Install dependencies**

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

**Step 4: Configure Java 17**

Install JDK 17 and configure:

```powershell
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.x.x-hotspot"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"

java -version
```

Replace the JDK path with your installed folder.

**Step 5: Execute the complete pipeline**

```powershell
python run_pipeline.py --clean
```

**Step 6: Run automated tests**

```powershell
pytest tests -q
```

Expected result:

```text
29 passed
```

## 5. Pipeline Features

- Six datasets processed through Bronze, Silver and Gold.
- Explicit schemas and ingestion metadata.
- Data type conversion and date normalization.
- Duplicate removal and foreign-key validation.
- Invalid records preserved with rejection reasons.
- Data quality reconciliation.
- Idempotent pipeline execution.
- Seven analytical Gold tables.

**Key design principle:** No silent data loss.

```text
Bronze Records = Silver Records + Rejected Records
```

## 6. Generated Reports

| Output | Generated |
|---|---:|
| CSV reports | 12 |
| PNG visualizations | 5 |
| Excel workbook | 1 |
| Gold analytics tables | 7 |

Excel workbook: `output/reports/retailpulse_report.xlsx`

Charts include:
- Monthly Revenue
- Top Products
- Customer Analysis
- Payment Analysis
- Delivery Performance

Open reports directly:

```powershell
Start-Process "$PWD\output\reports"
```

## 7. Actual Execution Results

<escape>Successful local execution on 27 November 2026.</escape>

| Metric | Result |
|---|---:|
| Raw records ingested | 29,492 |
| Clean Silver records | 28,116 |
| Rejected records | 1,376 |
| Gold analytics tables | 7 |
| Data reconciliation | Passed |
| Pipeline execution time | 161.3 seconds |
| Automated tests | 29/29 passed |

Additional business metrics from the sample dataset:

- Total revenue: ₹1,53,41,861.56
- Payment success rate: 73.39%
- On-time delivery rate: 53.31%

<escape>**Final Status: Successfully executed and validated locally using PySpark and Delta Lake.**</escape>

## 8. Databricks Compatibility

The project is designed to detect the Databricks runtime and use its built-in Delta Lake support.

The local implementation has been tested successfully. Actual Databricks deployment remains future validation work.

## 9. Troubleshooting

| Issue | Solution |
|---|---|
| Java not found | Install JDK 17 and configure JAVA_HOME |
| PowerShell activation error | Use `.\.venv\Scripts\Activate.ps1` |
| Windows Hadoop errors | Run `scripts/setup_windows.ps1` |
| ModuleNotFoundError | Execute commands from project root |
| Delta dependency unavailable | Use automatic Parquet fallback |

## 10. Future Enhancements

- Incremental data ingestion and CDC using Delta MERGE.
- Structured Streaming.
- Delta Lake Time Travel.
- Databricks SQL dashboards.
- Lakeflow Jobs scheduling.

---

**Author:** Kuldeep Jhorar

**GitHub:** https://github.com/kuldeepjhorar40/retailPulse-Databrick-pipeline