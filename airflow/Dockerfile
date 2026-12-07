# Start from the official battle-tested Apache Airflow 3.3.1 image
FROM apache/airflow:3.3.1-python3.12

# Switch to the non-root airflow user (strict security best practice)
USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-google \
    dbt-bigquery \
    pandas \
    pyarrow \
    python-dotenv