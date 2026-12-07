"""
Master End-to-End Aviation Data Engineering Pipeline DAG.

Orchestrates:
  1. Local validation & idempotent upload to GCS Bronze (scripts/ingest_to_gcs.py)
  2. Syncing latest PySpark code to GCS (spark_jobs/bronze_to_bq.py)
  3. Pulling & acknowledging GCS->Pub/Sub arrival events
  4. Dataproc Serverless PySpark batch -> BigQuery aviation_bronze
  5. dbt run -> BigQuery aviation_silver (views) & aviation_gold (Star Schema)
  6. dbt test -> 31 automated data-quality & referential-integrity assertions
"""

from datetime import datetime, timedelta
import logging
import os
from pathlib import Path
import subprocess

from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import dag, task
from google.api_core.exceptions import DeadlineExceeded
from google.cloud import pubsub_v1, storage

logger = logging.getLogger("airflow.task")

# Read config from .env (mounted via docker-compose.yaml) — zero hardcoded secrets!
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "aviation-data-pipeline")
GCP_REGION = os.getenv("GCP_REGION", "us-central1")
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "aviation-data-pipeline-aviation-lake")
BQ_DATASET_BRONZE = os.getenv("BQ_DATASET_BRONZE", "aviation_bronze")
PUBSUB_SUB_NAME = "aviation-raw-file-arrivals-sub"
DATAPROC_SA = f"aviation-dataproc-sa@{GCP_PROJECT_ID}.iam.gserviceaccount.com"

DBT_DIR = "/opt/airflow/dbt_aviation"


@dag(
    dag_id="02_aviation_e2e_pipeline",
    description="End-to-end Aviation pipeline: GCS -> Pub/Sub -> Dataproc Spark -> BigQuery dbt",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,  # Prevent two overlapping runs from colliding in BigQuery
    default_args={
        "owner": "data_engineering",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["aviation", "production", "gcp", "dataproc", "dbt"],
)
def aviation_e2e_pipeline():
    @task
    def ingest_raw_to_gcs() -> str:
        """Task 1: Validate local files & idempotently upload to GCS bronze/."""
        result = subprocess.run(
            ["python", "/opt/airflow/scripts/ingest_to_gcs.py"],
            capture_output=True,
            text=True,
            check=False,
        )
        logger.info(result.stdout)
        if result.stderr:
            logger.info(result.stderr)
        if result.returncode != 0:
            raise RuntimeError(f"Ingestion failed with exit code {result.returncode}")
        return "INGESTION_OK"

    @task
    def sync_spark_script_to_gcs() -> str:
        """Task 2: Upload latest PySpark script to GCS so Dataproc runs current code."""
        local_script = Path("/opt/airflow/spark_jobs/bronze_to_bq.py")
        if not local_script.exists():
            raise FileNotFoundError(f"Missing Spark script: {local_script}")

        client = storage.Client(project=GCP_PROJECT_ID)
        blob = client.bucket(GCS_BUCKET_NAME).blob("spark_jobs/bronze_to_bq.py")
        blob.upload_from_filename(str(local_script))

        gcs_uri = f"gs://{GCS_BUCKET_NAME}/spark_jobs/bronze_to_bq.py"
        logger.info("Synced PySpark script -> %s", gcs_uri)
        return gcs_uri

    @task
    def ack_pubsub_arrival_events() -> int:
        """Task 3: Pull & acknowledge pending GCS file-arrival notifications from Pub/Sub."""
        subscriber = pubsub_v1.SubscriberClient()
        sub_path = subscriber.subscription_path(GCP_PROJECT_ID, PUBSUB_SUB_NAME)

        try:
            response = subscriber.pull(
                request={"subscription": sub_path, "max_messages": 20},
                timeout=10.0,
            )
        except DeadlineExceeded:
            logger.info("No new Pub/Sub arrival events (mailbox empty — files already up to date).")
            return 0

        received = response.received_messages
        if not received:
            logger.info("No new Pub/Sub arrival events (files were already up to date in GCS).")
            return 0

        ack_ids = []
        for msg in received:
            attrs = dict(msg.message.attributes)
            logger.info("Pub/Sub Arrival Event | object=%s", attrs.get("objectId", "unknown"))
            ack_ids.append(msg.ack_id)

        subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})
        logger.info("Acknowledged %d Pub/Sub arrival event(s).", len(ack_ids))
        return len(ack_ids)
    
    # Task 4: Official GCP Operator — Dataproc Serverless PySpark Batch (scales to 0 automatically!)
    run_dataproc_bronze_to_bq = DataprocCreateBatchOperator(
        task_id="run_dataproc_bronze_to_bq",
        project_id=GCP_PROJECT_ID,
        region=GCP_REGION,
        # Unique lowercase batch ID per DAG run using Airflow's Jinja template
        batch_id="aviation-e2e-{{ ts_nodash | lower }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{GCS_BUCKET_NAME}/spark_jobs/bronze_to_bq.py",
                "args": [
                    f"--project-id={GCP_PROJECT_ID}",
                    f"--bucket={GCS_BUCKET_NAME}",
                    f"--bronze-dataset={BQ_DATASET_BRONZE}",
                ],
            },
            "runtime_config": {
                "version": "2.2",
            },
            "environment_config": {
                "execution_config": {
                    "service_account": DATAPROC_SA,
                    "ttl": "900s",
                }
            },
        },
        retries=0,  # Avoid blindly paying twice if Spark fails; debug first!
    )

    @task.bash
    def dbt_run_silver_and_gold() -> str:
        """Task 5: Run dbt to build all 4 Silver views and 5 Gold Star Schema tables."""
        return f"dbt run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

    @task.bash
    def dbt_test_data_quality() -> str:
        """Task 6: Run all 31 automated dbt data-quality & foreign-key tests."""
        return f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

    # Instantiate TaskFlow tasks
    t_ingest = ingest_raw_to_gcs()
    t_sync_spark = sync_spark_script_to_gcs()
    t_pubsub = ack_pubsub_arrival_events()
    t_dbt_run = dbt_run_silver_and_gold()
    t_dbt_test = dbt_test_data_quality()

    # Wire the production dependency graph!
    t_ingest >> t_pubsub
    # TODO #3: Wire the rest of the pipeline in exact order!
    # Both t_pubsub AND t_sync_spark must finish before run_dataproc_bronze_to_bq starts,
    # followed by t_dbt_run, followed by t_dbt_test!
    # Hint: [t_pubsub, t_sync_spark] >> run_dataproc_bronze_to_bq >> t_dbt_run >> t_dbt_test
    [t_pubsub, t_sync_spark] >> run_dataproc_bronze_to_bq >> t_dbt_run >> t_dbt_test


aviation_e2e_pipeline()