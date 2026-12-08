# gcp-aviation-data-pipeline
End-to-end GCP Data Engineering pipeline (Airflow, GCS, Pub/Sub, Dataproc PySpark, BigQuery, dbt, Terraform, Looker Studio)
# ✈️ GCP End-to-End Aviation Data Engineering Pipeline

![Aviation Pipeline CI](https://github.com/ShashankManiRai/gcp-aviation-data-pipeline/actions/workflows/ci.yml/badge.svg)

A production-grade, cost-optimized **Medallion Architecture (Bronze → Silver → Gold)** cloud data pipeline on Google Cloud Platform that ingests heterogeneous OpenFlights datasets (`CSV`, `Gzip SOH`, `Snappy Parquet`), transforms them into a Star Schema with geospatial flight distances, and serves an interactive executive BI dashboard—for **₹0 idle cost** and **~₹3 per end-to-end cloud run**.

---

## 🏗️ System Architecture

```mermaid
flowchart LR
    A["Local OpenFlights Raw Files\n(CSV, Gzip SOH, Parquet)"] -->|Python Validator + SHA-256| B["GCS Bronze Lake\n(7-day temp/ Lifecycle)"]
    B -->|OBJECT_FINALIZE| C["Cloud Pub/Sub\n(Topic + Pull Sub)"]
    C --> D["Apache Airflow 3.3.1\n(Docker LocalExecutor)"]
    D -->|DataprocCreateBatchOperator| E["Dataproc Serverless\n(PySpark 2.2, Scales to 0)"]
    E --> F["BigQuery Bronze\n(4 Raw Tables)"]
    F -->|dbt run| G["BigQuery Silver\n(4 Cleaned Views)"]
    G -->|dbt run + 34 tests| H["BigQuery Gold\n(5 Clustered Star Schema Tables)"]
    H --> I["Looker Studio\nExecutive Dashboard"]
```

---

## 📊 Executive Dashboard Preview

![Global Aviation Routes Dashboard](docs/dashboard_preview.png)

**Sample Live Insight:** Based on `aviation_gold.fact_routes`, the #1 busiest airline by total directional routes in the dataset is **RyanAir**.

---

## 🛠️ Tech Stack & Engineering Highlights

| Layer | Tooling | Production Engineering Decision |
|---|---|---|
| **Infrastructure as Code** | Terraform (30 GCP Resources) | Remote GCS state with Object Versioning; zero ClickOps; least-privilege IAM split between `aviation-pipeline-sa` and `aviation-dataproc-sa`. |
| **Ingestion & Validation** | Python, `pandas`, `pyarrow` | Fail-fast schema & file-size validation + **SHA-256 metadata idempotency** (unchanged files skip upload & prevent duplicate Pub/Sub events). |
| **Event Trigger** | GCS Notification → Cloud Pub/Sub | Prefix-scoped (`bronze/`) `OBJECT_FINALIZE` notifications decoupled from temp Spark staging files. |
| **Distributed Processing** | Dataproc Serverless (PySpark 2.2) | Ephemeral compute (`ttl=15m`) replaces always-on clusters; handles headerless CSVs, `\x01`-delimited `.csv.gz`, and string-typed Parquet IDs. |
| **Transformation & Modeling** | `dbt-core`, `dbt-bigquery` | Medallion views (Silver) + clustered Star Schema (Gold) with BigQuery `ST_DISTANCE()` km calculations and `100 MB` `maximum_bytes_billed` hard cap. |
| **Orchestration** | Apache Airflow 3.3.1 (Docker) | 6-task TaskFlow DAG (`02_aviation_e2e_pipeline`); zero static JSON keys via read-only (`:ro`) GCP ADC credential mount. |
| **Quality & CI/CD** | `pytest`, dbt Tests, GitHub Actions | 3 local unit tests + 34 automated dbt tests (schema, referential integrity, singular GPS/distance assertions) + keyless CI (`terraform init -backend=false`). |
| **BI & Analytics** | Looker Studio | Connected directly to clustered Gold tables (`fact_routes` & `bridge_route_equipment`) for sub-2-second interactive filtering. |

---

## 🐛 Real-World Data Quality Bugs Solved

1. **Multi-Plane Fan-Out Explosion (`CN1` Trap):** Multiple Cessna variants share the single IATA code `CN1`. Direct joins multiply route counts by 4x. Solved by deduplicating `dim_planes` via `STRING_AGG()` and unnesting multi-aircraft route strings (`73W 733 73C`) into `bridge_route_equipment`.
2. **Broken Null Tokens & Types:** Raw files mixed `\N`, `-`, `N/A`, lowercase `n`, and string-typed IDs inside Parquet. Normalized in PySpark and mapped missing foreign keys to a `-1` (`Unknown`) sentinel so Gold joins never silently drop valid routes.
3. **Deterministic Surrogate Keys:** Source routes lacked primary keys; generated repeatable `MD5` `route_id` hashes so re-runs stay 100% idempotent.

---

## 💰 FinOps & Cost Engineering

* **Idle Cloud Cost:** **₹0.00 / month** (GCS `us-central1`, BigQuery, Pub/Sub inside Always Free; local Docker Airflow replaces ~₹25,000+/month Cloud Composer).
* **Per-Run Compute Cost:** **~₹2.80 – ₹4.60** per full E2E run (Dataproc Serverless runs ~2.5 min and auto-terminates).
* **Hard Guardrails:** GCP Billing Budget Alert + 7-day GCS `temp/` lifecycle auto-delete + `15m` Dataproc TTL + `100 MB` BigQuery `maximum_bytes_billed`.

---

## 🚀 Quickstart (Run Locally)

```bash
# 1. Authenticate with GCP using Application Default Credentials (no JSON keys!)
gcloud auth application-default login
gcloud config set project aviation-data-pipeline

# 2. Provision all 30 GCP resources with Terraform
cd infra/terraform
terraform init && terraform apply

# 3. Start Apache Airflow 3.3.1 (with GCP + dbt pre-installed)
cd ../../airflow
docker compose up -d --build

# 4. Open http://localhost:8080 and trigger DAG: 02_aviation_e2e_pipeline
```

---

## 🧪 Running Automated Tests

```bash
# Python ingestion unit tests (offline, uses pytest tmp_path)
python -m pytest -v

# dbt data-quality & custom SQL business assertions (34 tests)
dbt test --project-dir dbt_aviation --profiles-dir dbt_aviation
```

---

## 👤 Author

Shashank Mani Rai — [LinkedIn](https://www.linkedin.com/in/shashank-mani-rai/)