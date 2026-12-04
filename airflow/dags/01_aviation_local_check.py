"""
First Aviation Pipeline DAG (Local Verification).

Checks that all 4 OpenFlights source files exist locally, counts rows
in airport.csv, and logs a clean readiness summary using Airflow XComs.
"""

from datetime import datetime, timedelta
import logging
from pathlib import Path

from airflow.sdk import dag, task

logger = logging.getLogger("airflow.task")

RAW_DATA_DIR = Path("/opt/airflow/data/raw")
EXPECTED_FILES = [
    "airport.csv",
    "airline.csv",
    "plane.csv.gz",
    "routes.snappy.parquet",
]


@dag(
    dag_id="01_aviation_local_check",
    description="Verify local OpenFlights aviation files before cloud ingestion",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Manual trigger only while testing
    catchup=False,  # Never backfill old dates
    default_args={
        "owner": "data_engineering",
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=2),
    },
    tags=["aviation", "milestone-3", "local-check"],
)
def aviation_local_check_pipeline():
    @task
    def check_raw_files() -> dict:
        """Task 1: Verify all 4 source files exist and return tiny size metadata (XCom)."""
        file_report = {}
        missing = []

        for filename in EXPECTED_FILES:
            filepath = RAW_DATA_DIR / filename
            if filepath.exists():
                size_kb = round(filepath.stat().st_size / 1024, 2)
                file_report[filename] = size_kb
                logger.info("FOUND: %s (%.2f KB)", filename, size_kb)
            else:
                missing.append(filename)

        if missing:
            raise FileNotFoundError(f"Missing required raw files: {missing}")

        return file_report

    @task
    def count_airport_rows(file_report: dict) -> dict:
        """Task 2: Count total records in airport.csv (runs ONLY after Task 1 passes)."""
        airport_path = RAW_DATA_DIR / "airport.csv"
        with airport_path.open("r", encoding="utf-8") as f:
            row_count = sum(1 for _ in f)

        if row_count == 0:
            raise ValueError("airport.csv is empty!")

        logger.info("Verified airport.csv row count: %d rows", row_count)
        return {
            "files_checked": len(file_report),
            "airport_rows": row_count,
            "total_kb": round(sum(file_report.values()), 2),
        }

    @task
    def log_readiness_summary(summary: dict) -> None:
        """Task 3: Print final verification summary."""
        logger.info("=========================================")
        logger.info("AVIATION LOCAL CHECK PASSED!")
        logger.info("Files Verified   : %d / 4", summary["files_checked"])
        logger.info("Total Data Size  : %.2f KB", summary["total_kb"])
        logger.info("Airport Row Count: %d", summary["airport_rows"])
        logger.info("=========================================")

    # Wire the pipeline order: Task 1 -> Task 2 -> Task 3
    files_metadata = check_raw_files()
    row_summary = count_airport_rows(files_metadata)
    log_readiness_summary(row_summary)


# Register the DAG so Airflow discovers it
aviation_local_check_pipeline()