"""
Dataproc Serverless PySpark Job: GCS Bronze -> BigQuery aviation_bronze.

Reads all 4 heterogeneous OpenFlights files from GCS, enforces explicit schemas,
normalizes messy null tokens ('\\N', '-', 'N/A', ''), fixes string-typed route IDs,
attaches an ingestion audit timestamp, and writes idempotently to BigQuery.
"""

import argparse
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


def clean_null_tokens(df: DataFrame, string_cols: list[str]) -> DataFrame:
    """Trim whitespace and convert '\\N', '-', 'N/A', or '' into true SQL NULL."""
    for col_name in string_cols:
        trimmed = F.trim(F.col(col_name))
        df = df.withColumn(
            col_name,
            F.when(trimmed.isin("", "-", "N/A", "\\N"), F.lit(None)).otherwise(trimmed),
        )
    return df


def write_to_bigquery(df: DataFrame, project_id: str, dataset: str, table: str, bucket: str) -> None:
    """Idempotently overwrite a BigQuery Bronze table using the free GCS batch load path."""
    full_table = f"{project_id}.{dataset}.{table}"
    df_with_audit = df.withColumn("_ingested_at", F.current_timestamp())

    (
        df_with_audit.write.format("bigquery")
        .option("table", full_table)
        .option("temporaryGcsBucket", bucket)
        .mode("overwrite")
        .save()
    )
    print(f"[OK] Loaded {df_with_audit.count()} rows -> {full_table}")


def process_airports(spark: SparkSession, bronze_uri: str) -> DataFrame:
    """Parse headerless airport.csv with an explicit production StructType schema."""
    schema = StructType([
        StructField("airport_id", LongType(), False),
        StructField("name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("country", StringType(), True),
        StructField("iata", StringType(), True),
        StructField("icao", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("altitude_ft", LongType(), True),
        StructField("timezone_offset", DoubleType(), True),
        StructField("dst", StringType(), True),
        StructField("tz_database_time_zone", StringType(), True),
        StructField("type", StringType(), True),
        StructField("source", StringType(), True),
    ])

    df = (
        spark.read.schema(schema)
        .option("header", "false")
        .option("nullValue", "\\N")
        .csv(f"{bronze_uri}/airports/airport.csv")
    )
    return clean_null_tokens(df, ["name", "city", "country", "iata", "icao", "dst", "tz_database_time_zone"])


def process_airlines(spark: SparkSession, bronze_uri: str) -> DataFrame:
    """Parse headerless airline.csv, clean nulls, and fix the lowercase 'n' bug in active."""
    schema = StructType([
        StructField("airline_id", LongType(), False),
        StructField("name", StringType(), True),
        StructField("alias", StringType(), True),
        StructField("iata", StringType(), True),
        StructField("icao", StringType(), True),
        StructField("callsign", StringType(), True),
        StructField("country", StringType(), True),
        StructField("active", StringType(), True),
    ])

    df = (
        spark.read.schema(schema)
        .option("header", "false")
        .option("nullValue", "\\N")
        .csv(f"{bronze_uri}/airlines/airline.csv")
    )
    df = clean_null_tokens(df, ["name", "alias", "iata", "icao", "callsign", "country", "active"])

    # Standardize the "active" column to uppercase using F.upper(F.col("active"))!
    df = df.withColumn("active", F.upper(F.col("active")))
    return df


def process_planes(spark: SparkSession, bronze_uri: str) -> DataFrame:
    """Parse gzip-compressed, SOH-delimited plane.csv.gz (WITH header)."""
    df = (
        spark.read.option("header", "true")
        .option("sep", "\x01")
        .option("nullValue", "\\N")
        .csv(f"{bronze_uri}/planes/plane.csv.gz")
    )
    # Rename columns with spaces to clean snake_case for BigQuery
    df = (
        df.withColumnRenamed("Name", "plane_name")
        .withColumnRenamed("IATA Code", "iata_code")
        .withColumnRenamed("ICAO Code", "icao_code")
    )
    return clean_null_tokens(df, ["plane_name", "iata_code", "icao_code"])


def process_routes(spark: SparkSession, bronze_uri: str) -> DataFrame:
    """Parse routes.snappy.parquet and safely cast string IDs (with '\\N') to BIGINT."""
    df = spark.read.parquet(f"{bronze_uri}/routes/routes.snappy.parquet")

    # Clean '\\N' strings in all text columns first
    df = clean_null_tokens(
        df,
        ["airline", "airline_id", "src_airport", "src_airport_id", "dest_airport", "dest_airport_id", "codeshare", "equipment"],
    )

    # Example for the first one is done — complete the other two right below it:
    df = (
        df.withColumn("airline_id", F.col("airline_id").cast(LongType()))
        .withColumn("src_airport_id", F.col("src_airport_id").cast(LongType()))
        .withColumn("dest_airport_id", F.col("dest_airport_id").cast(LongType()))
        .withColumn("stops", F.col("stops").cast(IntegerType()))
    )
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Load OpenFlights GCS Bronze files into BigQuery.")
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--bronze-dataset", default="aviation_bronze")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("aviation-bronze-to-bigquery").getOrCreate()
    bronze_uri = f"gs://{args.bucket}/bronze"

    write_to_bigquery(process_airports(spark, bronze_uri), args.project_id, args.bronze_dataset, "airports_raw", args.bucket)
    write_to_bigquery(process_airlines(spark, bronze_uri), args.project_id, args.bronze_dataset, "airlines_raw", args.bucket)
    write_to_bigquery(process_planes(spark, bronze_uri), args.project_id, args.bronze_dataset, "planes_raw", args.bucket)
    write_to_bigquery(process_routes(spark, bronze_uri), args.project_id, args.bronze_dataset, "routes_raw", args.bucket)

    spark.stop()


if __name__ == "__main__":
    main()