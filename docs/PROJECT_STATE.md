# GCP Aviation Data Pipeline — Project State

## Current Status
- **Active Milestone:** Milestone 2 (Local Development Environment)
- **Progress:** 20% (3 / 15 Milestones upon M2 verification)
- **GCP Account:** 90-Day / $300 Free Trial (~₹28,569 credits)
- **Approved Region:** `us-central1` (Always Free eligible for GCS + BigQuery)

## Approved Production Architecture
- **Source Data:** OpenFlights multi-format dataset (`airport.csv`, `airline.csv`, `plane.csv.gz`, `routes.snappy.parquet`)
- **Ingestion:** Python validation + GCS Raw (`bronze/`) + Cloud Pub/Sub arrival event
- **Processing:** Dataproc Serverless (PySpark) — scales to zero after job ends
- **Warehouse & Modeling:** BigQuery + dbt (Bronze → Silver → Gold Star Schema)
- **Orchestration:** Local Apache Airflow 2.10.x (Docker Compose, LocalExecutor — 8 GB RAM optimized)
- **Infrastructure as Code:** Terraform
- **CI/CD:** GitHub Actions (ruff, pytest, DAG syntax checks, terraform validate)
- **BI Dashboard:** Looker Studio

## Milestone Ledger
- [x] M0: Data & Reference Repo Audit — **PASSED**
- [x] M1: Architecture & Credit Safety Sign-Off — **PASSED**
- [ ] M2: Local Environment Setup — **IN PROGRESS**
- [ ] M3: Apache Airflow Foundation — **NOT RUN**
- [ ] M4: Terraform Foundation & GCP Auth — **NOT RUN**
- [ ] M5–M14: Build, Test, Dashboard, CI/CD & Acceptance — **NOT RUN**