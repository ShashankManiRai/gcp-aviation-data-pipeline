"""
Stage 1 Ingestion: Local Validation & Idempotent Upload to GCS Bronze Zone.

Validates all 4 OpenFlights source files locally (format, non-empty, column count),
computes a SHA-256 fingerprint for idempotency, and uploads to:
  gs://<GCS_BUCKET_NAME>/bronze/<entity>/<filename>

Uploading to 'bronze/' automatically triggers our Terraform-managed
GCS -> Pub/Sub event notification (aviation-raw-file-arrivals).
"""

import argparse
import hashlib
import logging
import os
from pathlib import Path

from dotenv import load_dotenv
from google.cloud import storage
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("aviation_ingest")

# Source file contract: (entity_folder, filename, expected_column_count, file_kind)
FILE_CONTRACTS = [
    ("airports", "airport.csv", 14, "csv_no_header"),
    ("airlines", "airline.csv", 8, "csv_no_header"),
    ("planes", "plane.csv.gz", 3, "gzip_soh"),
    ("routes", "routes.snappy.parquet", 9, "parquet"),
]


def compute_sha256(filepath: Path) -> str:
    """Compute a unique SHA-256 digital fingerprint for a file."""
    hasher = hashlib.sha256()
    with filepath.open("rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def validate_file(filepath: Path, expected_cols: int, file_kind: str) -> int:
    """Validate file existence, non-zero size, parseability, and column count. Returns row count."""
    if not filepath.exists():
        raise FileNotFoundError(f"Missing required source file: {filepath}")

    if filepath.stat().st_size == 0:
        raise ValueError(f"Source file is empty (0 bytes): {filepath.name}")

    if file_kind == "csv_no_header":
        df = pd.read_csv(filepath, header=None)
    elif file_kind == "gzip_soh":
        df = pd.read_csv(filepath, sep="\x01", compression="gzip")
    elif file_kind == "parquet":
        df = pd.read_parquet(filepath)
    else:
        raise ValueError(f"Unsupported file_kind: {file_kind}")

    row_count, actual_cols = df.shape
    if actual_cols != expected_cols:
        raise ValueError(
            f"Schema mismatch in {filepath.name}: expected {expected_cols} cols, got {actual_cols}"
        )
    if row_count == 0:
        raise ValueError(f"Zero data rows found in {filepath.name}")

    return row_count


def upload_if_changed(
    bucket: storage.Bucket,
    local_path: Path,
    gcs_blob_path: str,
    file_hash: str,
    row_count: int,
    force: bool = False,
) -> str:
    """Idempotent upload: skip if GCS already holds the exact same SHA-256 fingerprint."""
    blob = bucket.blob(gcs_blob_path)

    if not force and blob.exists():
        blob.reload()
        remote_hash = (blob.metadata or {}).get("sha256")
        if remote_hash == file_hash:
            logger.info("SKIPPED (unchanged) | gs://%s/%s", bucket.name, gcs_blob_path)
            return "SKIPPED"

    # Attach audit metadata before uploading
    blob.metadata = {
        "sha256": file_hash,
        "row_count": str(row_count),
        "source_system": "openflights",
    }
    blob.upload_from_filename(str(local_path))
    logger.info(
        "UPLOADED | gs://%s/%s | rows=%d | sha256=%s...",
        bucket.name,
        gcs_blob_path,
        row_count,
        file_hash[:12],
    )
    return "UPLOADED"


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate and upload aviation files to GCS Bronze.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force re-upload even if file SHA-256 matches GCS.",
    )
    args = parser.parse_args()

    # Load GCP_PROJECT_ID and GCS_BUCKET_NAME from local .env file
    load_dotenv()
    project_id = os.getenv("GCP_PROJECT_ID")
    bucket_name = os.getenv("GCS_BUCKET_NAME")

    if not project_id or not bucket_name:
        raise EnvironmentError("Missing GCP_PROJECT_ID or GCS_BUCKET_NAME in your .env file!")

    raw_dir = Path(__file__).resolve().parent.parent / "data" / "raw"
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    summary = {"UPLOADED": 0, "SKIPPED": 0}

    for entity, filename, expected_cols, file_kind in FILE_CONTRACTS:
        local_path = raw_dir / filename
        row_count = validate_file(local_path, expected_cols, file_kind)
        file_hash = compute_sha256(local_path)

        # Remember: our Terraform Pub/Sub trigger watches the "bronze/" prefix!
        # Target format should look like: "bronze/airports/airport.csv"
        gcs_blob_path = f"bronze/{entity}/{filename}"

        status = upload_if_changed(
            bucket=bucket,
            local_path=local_path,
            gcs_blob_path=gcs_blob_path,
            file_hash=file_hash,
            row_count=row_count,
            force=args.force,
        )
        summary[status] += 1

    logger.info(
        "INGESTION COMPLETE | Uploaded: %d | Skipped: %d",
        summary["UPLOADED"],
        summary["SKIPPED"],
    )


if __name__ == "__main__":
    main()