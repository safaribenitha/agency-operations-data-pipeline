# Real-Time Operational Intelligence Pipeline

Portfolio-ready data engineering project that reconciles mocked agency CRM data
from HubSpot with PSA/project delivery data from Scoro. The pipeline produces a
BI-ready fact table, validation report, KPI summary, CSV exports, and an optional
PostgreSQL upsert.

## Business Problem

Agencies often track revenue and delivery in separate systems. Sales teams manage
won deals in a CRM, while delivery teams track project hours in a PSA system.
When those systems drift apart, leadership loses visibility into utilization,
over-servicing, orphaned projects, and revenue leakage.

This project demonstrates how a data engineering pipeline can reconcile those
systems into a clean operational dataset for BI dashboards.

## What The Pipeline Does

- Ingests mocked HubSpot CRM deal data.
- Ingests mocked Scoro PSA project data.
- Validates source data quality.
- Merges CRM and PSA records on `deal_id` / `contract_id`.
- Flags orphaned Scoro projects with no matching HubSpot deal.
- Flags HubSpot deals without a matching Scoro project.
- Cleans missing statuses and numeric values.
- Calculates utilization rate and revenue leakage.
- Produces terminal validation and KPI summaries.
- Saves all important outputs to CSV files.
- Optionally upserts the cleaned fact dataset to PostgreSQL.

## Project Files

```text
.
├── agency_operations_pipeline.py
├── requirements.txt
├── README.md
└── outputs/
    ├── source_hubspot_crm.csv
    ├── source_scoro_psa.csv
    ├── fact_agency_operations.csv
    ├── data_validation_results.csv
    └── kpi_summary.csv
```

The `outputs/` folder is created automatically when the pipeline runs.

## Setup

Create and activate a virtual environment:

```bash
python -m venv .venv
```

On Windows PowerShell:

```bash
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Run The Pipeline

```bash
python agency_operations_pipeline.py
```

If `DATABASE_URL` is not set, the pipeline still runs fully and writes local CSV
outputs. The PostgreSQL write is skipped.

## Optional PostgreSQL Upsert

Set a PostgreSQL connection string before running:

```bash
set DATABASE_URL=postgresql+psycopg2://user:password@localhost:5432/agency_bi
python agency_operations_pipeline.py
```

On PowerShell:

```powershell
$env:DATABASE_URL="postgresql+psycopg2://user:password@localhost:5432/agency_bi"
python agency_operations_pipeline.py
```

The pipeline upserts into:

```text
fact_agency_operations
```

The upsert key is `record_key`, which uses `project_id` when a PSA project
exists and falls back to `deal_id` for CRM-only records.

## Output CSVs

| File | Description |
| --- | --- |
| `source_hubspot_crm.csv` | Mocked CRM source extract. |
| `source_scoro_psa.csv` | Mocked PSA source extract. |
| `fact_agency_operations.csv` | Cleaned BI-ready operational fact table. |
| `data_validation_results.csv` | PASS/WARN/FAIL validation checks. |
| `kpi_summary.csv` | Agency-wide KPI summary for dashboard tiles. |

## KPI Definitions

**Utilization Rate**

```text
(hours_logged / hours_budgeted) * 100
```

**Revenue Leakage**

```text
max(hours_logged - hours_budgeted, 0) * 150
```

The pipeline assumes an internal delivery cost of `$150/hour`.

## Skills Demonstrated

- Data ingestion and source modeling with Pandas.
- CRM and PSA reconciliation logic.
- Data quality validation and observability.
- KPI engineering for BI dashboards.
- CSV data product generation.
- PostgreSQL upsert pattern with SQLAlchemy.
- Production-style logging and error handling.
