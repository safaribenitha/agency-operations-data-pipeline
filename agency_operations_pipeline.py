"""Portfolio-ready agency operations data pipeline.

This project-style script mocks CRM and PSA source data, validates source and
transformed records, reconciles operational entities, calculates BI dashboard
KPIs, exports CSV artifacts, and optionally upserts the fact table to PostgreSQL.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    Float,
    MetaData,
    String,
    Table,
    create_engine,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Engine


FACT_TABLE_NAME = "fact_agency_operations"
INTERNAL_COST_PER_HOUR = 150.0
OUTPUT_DIR = Path("outputs")

logger = logging.getLogger("agency_operations_pipeline")


def configure_logging() -> None:
    """Configure readable terminal logging for pipeline execution."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%H:%M:%S",
    )


def print_section(title: str) -> None:
    """Print a clean terminal section header."""
    print(f"\n{'=' * 80}")
    print(title)
    print("=" * 80)


def ingest_mock_sources() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Mock HubSpot CRM and Scoro PSA extracts."""
    logger.info("Ingesting mocked HubSpot CRM data and Scoro PSA data")

    df_crm = pd.DataFrame(
        [
            {
                "deal_id": "D-1001",
                "client_name": "Northstar Health",
                "closed_won_date": "2026-01-15",
                "deal_value": 75000.00,
                "owner": "Avery Chen",
            },
            {
                "deal_id": "D-1002",
                "client_name": "FinEdge Capital",
                "closed_won_date": "2026-02-03",
                "deal_value": 120000.00,
                "owner": "Morgan Lee",
            },
            {
                "deal_id": "D-1003",
                "client_name": "BrightRoute Logistics",
                "closed_won_date": "2026-03-22",
                "deal_value": None,
                "owner": "Sam Rivera",
            },
            {
                "deal_id": "D-1004",
                "client_name": "CivicWorks Studio",
                "closed_won_date": "2026-04-11",
                "deal_value": 43000.00,
                "owner": "Jordan Patel",
            },
        ]
    )

    df_psa = pd.DataFrame(
        [
            {
                "project_id": "P-9001",
                "contract_id": "D-1001",
                "hours_logged": 430.0,
                "hours_budgeted": 400.0,
                "project_status": "Active",
            },
            {
                "project_id": "P-9002",
                "contract_id": "D-1002",
                "hours_logged": 610.0,
                "hours_budgeted": 700.0,
                "project_status": "On Hold",
            },
            {
                "project_id": "P-9003",
                "contract_id": "D-9999",
                "hours_logged": 125.0,
                "hours_budgeted": 100.0,
                "project_status": None,
            },
            {
                "project_id": "P-9004",
                "contract_id": "D-1003",
                "hours_logged": None,
                "hours_budgeted": 250.0,
                "project_status": "Planning",
            },
        ]
    )

    df_crm["closed_won_date"] = pd.to_datetime(df_crm["closed_won_date"]).dt.date

    logger.info("CRM rows: %s | PSA rows: %s", len(df_crm), len(df_psa))
    return df_crm, df_psa


def validation_row(
    check_name: str,
    status: str,
    failed_rows: int,
    details: str,
) -> dict[str, Any]:
    """Create a standardized validation result row."""
    return {
        "check_name": check_name,
        "status": status,
        "failed_rows": failed_rows,
        "details": details,
    }


def validate_sources(df_crm: pd.DataFrame, df_psa: pd.DataFrame) -> pd.DataFrame:
    """Validate source-level assumptions before transformation."""
    logger.info("Running source data validation checks")
    results: list[dict[str, Any]] = []

    duplicate_deals = int(df_crm["deal_id"].duplicated().sum())
    results.append(
        validation_row(
            "CRM deal_id uniqueness",
            "PASS" if duplicate_deals == 0 else "FAIL",
            duplicate_deals,
            "Each HubSpot deal_id should identify one CRM deal.",
        )
    )

    duplicate_projects = int(df_psa["project_id"].duplicated().sum())
    results.append(
        validation_row(
            "PSA project_id uniqueness",
            "PASS" if duplicate_projects == 0 else "FAIL",
            duplicate_projects,
            "Each Scoro project_id should identify one PSA project.",
        )
    )

    missing_contracts = int(df_psa["contract_id"].isna().sum())
    results.append(
        validation_row(
            "PSA contract_id completeness",
            "PASS" if missing_contracts == 0 else "WARN",
            missing_contracts,
            "Projects should contain a contract_id for CRM reconciliation.",
        )
    )

    negative_hours = int(
        (
            (pd.to_numeric(df_psa["hours_logged"], errors="coerce") < 0)
            | (pd.to_numeric(df_psa["hours_budgeted"], errors="coerce") < 0)
        ).sum()
    )
    results.append(
        validation_row(
            "PSA non-negative hours",
            "PASS" if negative_hours == 0 else "FAIL",
            negative_hours,
            "Hours logged and budgeted should not be negative.",
        )
    )

    missing_deal_values = int(df_crm["deal_value"].isna().sum())
    results.append(
        validation_row(
            "CRM deal_value completeness",
            "PASS" if missing_deal_values == 0 else "WARN",
            missing_deal_values,
            "Missing deal values are allowed but filled with 0 for BI reporting.",
        )
    )

    validation_results = pd.DataFrame(results)
    logger.info("Source validation completed with %s checks", len(validation_results))
    return validation_results


def merge_sources(df_crm: pd.DataFrame, df_psa: pd.DataFrame) -> pd.DataFrame:
    """Merge CRM and PSA records into one operational dataset."""
    logger.info("Reconciling PSA contract_id to CRM deal_id")

    merged = df_psa.merge(
        df_crm,
        how="outer",
        left_on="contract_id",
        right_on="deal_id",
        indicator=True,
    )

    merged["is_orphaned_scoro_project"] = merged["_merge"].eq("left_only")
    merged["is_hubspot_deal_without_project"] = merged["_merge"].eq("right_only")
    merged["record_key"] = merged["project_id"].fillna(merged["deal_id"])

    logger.info(
        "Unified rows: %s | orphaned Scoro projects: %s | HubSpot deals without projects: %s",
        len(merged),
        int(merged["is_orphaned_scoro_project"].sum()),
        int(merged["is_hubspot_deal_without_project"].sum()),
    )

    return merged.drop(columns=["_merge"])


def clean_and_reconcile(df_operations: pd.DataFrame) -> pd.DataFrame:
    """Clean missing values and normalize field types for BI use."""
    logger.info("Cleaning null statuses, numeric metrics, and text identifiers")

    cleaned = df_operations.copy()
    cleaned["project_status"] = cleaned["project_status"].fillna("Unknown")

    numeric_columns = ["deal_value", "hours_logged", "hours_budgeted"]
    for column in numeric_columns:
        cleaned[column] = pd.to_numeric(cleaned[column], errors="coerce").fillna(0.0)

    string_columns = [
        "record_key",
        "project_id",
        "contract_id",
        "deal_id",
        "client_name",
        "owner",
    ]
    for column in string_columns:
        cleaned[column] = cleaned[column].fillna("").astype(str)

    return cleaned


def calculate_kpis(df_operations: pd.DataFrame) -> pd.DataFrame:
    """Calculate utilization and revenue leakage at the fact grain."""
    logger.info("Calculating utilization rate and revenue leakage")

    enriched = df_operations.copy()
    hours_logged = enriched["hours_logged"]
    hours_budgeted = enriched["hours_budgeted"]

    enriched["utilization_rate"] = (
        hours_logged.div(hours_budgeted).where(hours_budgeted.gt(0), 0.0) * 100
    ).round(2)
    enriched["revenue_leakage"] = (
        (hours_logged - hours_budgeted).clip(lower=0.0) * INTERNAL_COST_PER_HOUR
    ).round(2)

    return enriched


def validate_fact_dataset(df_operations: pd.DataFrame) -> pd.DataFrame:
    """Validate the BI-ready fact dataset after transformation."""
    logger.info("Running transformed fact validation checks")
    results: list[dict[str, Any]] = []

    missing_keys = int((df_operations["record_key"].str.len() == 0).sum())
    results.append(
        validation_row(
            "Fact record_key completeness",
            "PASS" if missing_keys == 0 else "FAIL",
            missing_keys,
            "Every fact row must have a durable upsert key.",
        )
    )

    duplicate_keys = int(df_operations["record_key"].duplicated().sum())
    results.append(
        validation_row(
            "Fact record_key uniqueness",
            "PASS" if duplicate_keys == 0 else "FAIL",
            duplicate_keys,
            "The fact table upsert key should be unique.",
        )
    )

    null_statuses = int(df_operations["project_status"].isna().sum())
    results.append(
        validation_row(
            "Project status null handling",
            "PASS" if null_statuses == 0 else "FAIL",
            null_statuses,
            "Null statuses should be replaced with Unknown.",
        )
    )

    null_metrics = int(
        df_operations[
            ["deal_value", "hours_logged", "hours_budgeted", "utilization_rate", "revenue_leakage"]
        ]
        .isna()
        .any(axis=1)
        .sum()
    )
    results.append(
        validation_row(
            "Numeric metric completeness",
            "PASS" if null_metrics == 0 else "FAIL",
            null_metrics,
            "BI metric fields should not contain null values.",
        )
    )

    validation_results = pd.DataFrame(results)
    logger.info("Fact validation completed with %s checks", len(validation_results))
    return validation_results


def build_kpi_summary(df_operations: pd.DataFrame) -> pd.DataFrame:
    """Build an agency-wide KPI summary suitable for dashboard tiles."""
    total_logged = float(df_operations["hours_logged"].sum())
    total_budgeted = float(df_operations["hours_budgeted"].sum())
    utilization = round((total_logged / total_budgeted) * 100, 2) if total_budgeted else 0.0

    summary = {
        "total_projects": int((df_operations["project_id"].str.len() > 0).sum()),
        "matched_projects": int(
            (
                (df_operations["project_id"].str.len() > 0)
                & ~df_operations["is_orphaned_scoro_project"]
            ).sum()
        ),
        "orphaned_scoro_projects": int(df_operations["is_orphaned_scoro_project"].sum()),
        "hubspot_deals_without_projects": int(
            df_operations["is_hubspot_deal_without_project"].sum()
        ),
        "total_deal_value": round(float(df_operations["deal_value"].sum()), 2),
        "total_hours_logged": round(total_logged, 2),
        "total_hours_budgeted": round(total_budgeted, 2),
        "agency_utilization_rate": utilization,
        "total_revenue_leakage": round(float(df_operations["revenue_leakage"].sum()), 2),
    }

    return pd.DataFrame([summary])


def export_outputs(
    df_crm: pd.DataFrame,
    df_psa: pd.DataFrame,
    df_operations: pd.DataFrame,
    validation_results: pd.DataFrame,
    kpi_summary: pd.DataFrame,
    output_dir: Path = OUTPUT_DIR,
) -> None:
    """Save source, validation, fact, and KPI outputs as CSV files."""
    logger.info("Writing CSV outputs to %s", output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    df_crm.to_csv(output_dir / "source_hubspot_crm.csv", index=False)
    df_psa.to_csv(output_dir / "source_scoro_psa.csv", index=False)
    df_operations.to_csv(output_dir / "fact_agency_operations.csv", index=False)
    validation_results.to_csv(output_dir / "data_validation_results.csv", index=False)
    kpi_summary.to_csv(output_dir / "kpi_summary.csv", index=False)

    logger.info("CSV outputs saved successfully")


def print_validation_results(validation_results: pd.DataFrame) -> None:
    """Display validation results in the terminal."""
    print_section("Data Validation Results")
    print(validation_results.to_string(index=False))


def print_kpi_summary(kpi_summary: pd.DataFrame) -> None:
    """Display KPI summary in the terminal."""
    print_section("Agency KPI Summary")
    print(kpi_summary.to_string(index=False))


def print_output_manifest(output_dir: Path = OUTPUT_DIR) -> None:
    """Display generated CSV files in the terminal."""
    print_section("Generated CSV Outputs")
    for path in sorted(output_dir.glob("*.csv")):
        print(f"- {path}")


def define_fact_table(metadata: MetaData) -> Table:
    """Define the PostgreSQL fact table schema."""
    return Table(
        FACT_TABLE_NAME,
        metadata,
        Column("record_key", String(100), primary_key=True),
        Column("project_id", String(100)),
        Column("contract_id", String(100)),
        Column("deal_id", String(100)),
        Column("client_name", String(255)),
        Column("closed_won_date", Date),
        Column("deal_value", Float),
        Column("owner", String(255)),
        Column("hours_logged", Float),
        Column("hours_budgeted", Float),
        Column("project_status", String(100)),
        Column("is_orphaned_scoro_project", Boolean),
        Column("is_hubspot_deal_without_project", Boolean),
        Column("utilization_rate", Float),
        Column("revenue_leakage", Float),
        Column("loaded_at_utc", String(40)),
    )


def dataframe_to_records(df_operations: pd.DataFrame) -> list[dict[str, Any]]:
    """Prepare DataFrame rows for SQLAlchemy bulk upsert."""
    records_df = df_operations.copy()
    records_df["loaded_at_utc"] = pd.Timestamp.utcnow().isoformat()

    ordered_columns = [
        "record_key",
        "project_id",
        "contract_id",
        "deal_id",
        "client_name",
        "closed_won_date",
        "deal_value",
        "owner",
        "hours_logged",
        "hours_budgeted",
        "project_status",
        "is_orphaned_scoro_project",
        "is_hubspot_deal_without_project",
        "utilization_rate",
        "revenue_leakage",
        "loaded_at_utc",
    ]

    return records_df[ordered_columns].to_dict(orient="records")


def upsert_fact_agency_operations(df_operations: pd.DataFrame, engine: Engine) -> None:
    """Insert or update cleaned records into fact_agency_operations."""
    logger.info("Preparing PostgreSQL upsert into %s", FACT_TABLE_NAME)

    if df_operations.empty:
        logger.warning("Database write skipped because there are no records")
        return

    metadata = MetaData()
    fact_table = define_fact_table(metadata)
    records = dataframe_to_records(df_operations)

    with engine.begin() as connection:
        metadata.create_all(connection)

        statement = insert(fact_table).values(records)
        update_columns = {
            column.name: statement.excluded[column.name]
            for column in fact_table.columns
            if column.name != "record_key"
        }

        upsert_statement = statement.on_conflict_do_update(
            index_elements=["record_key"],
            set_=update_columns,
        )
        result = connection.execute(upsert_statement)

    logger.info("PostgreSQL upsert completed; affected rows: %s", result.rowcount)


def build_operational_fact_dataset() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Run ingestion, validation, reconciliation, and KPI enrichment."""
    df_crm, df_psa = ingest_mock_sources()
    source_validation = validate_sources(df_crm, df_psa)

    merged = merge_sources(df_crm=df_crm, df_psa=df_psa)
    cleaned = clean_and_reconcile(merged)
    df_operations = calculate_kpis(cleaned)

    fact_validation = validate_fact_dataset(df_operations)
    validation_results = pd.concat([source_validation, fact_validation], ignore_index=True)
    kpi_summary = build_kpi_summary(df_operations)

    return df_crm, df_psa, df_operations, validation_results, kpi_summary


def main() -> None:
    """Run the portfolio-ready agency operations pipeline."""
    configure_logging()
    print_section("Agency Operations Data Pipeline")
    logger.info("Pipeline started")

    try:
        df_crm, df_psa, df_operations, validation_results, kpi_summary = (
            build_operational_fact_dataset()
        )

        print_validation_results(validation_results)
        print_kpi_summary(kpi_summary)

        export_outputs(
            df_crm=df_crm,
            df_psa=df_psa,
            df_operations=df_operations,
            validation_results=validation_results,
            kpi_summary=kpi_summary,
        )
        print_output_manifest()

        database_url = os.getenv("DATABASE_URL")
        if database_url:
            logger.info("DATABASE_URL found; writing to PostgreSQL")
            engine = create_engine(database_url, pool_pre_ping=True)
            upsert_fact_agency_operations(df_operations, engine)
        else:
            logger.info("DATABASE_URL not set; PostgreSQL write skipped")

        logger.info("Pipeline completed successfully")
    except Exception:
        logger.exception("Pipeline failed")
        raise


if __name__ == "__main__":
    main()
