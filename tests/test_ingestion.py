"""
Unit tests for Stage 1 ingestion gatekeeper (scripts/ingest_to_gcs.py).
Uses pytest's built-in `tmp_path` fixture so zero real files or GCP calls are touched!
"""

import pytest

from scripts.ingest_to_gcs import compute_sha256, validate_file


def test_compute_sha256_is_deterministic(tmp_path):
    """Same file content must always produce the exact same SHA-256 fingerprint."""
    sample = tmp_path / "sample.csv"
    sample.write_text("1,Indira Gandhi Intl,Delhi,India\n", encoding="utf-8")

    hash_1 = compute_sha256(sample)
    hash_2 = compute_sha256(sample)

    assert len(hash_1) == 64
    assert hash_1 == hash_2


def test_validate_file_rejects_empty_file(tmp_path):
    """Gatekeeper must raise ValueError if a source file is 0 bytes."""
    empty_file = tmp_path / "empty.csv"
    empty_file.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="empty"):
        validate_file(empty_file, expected_cols=14, file_kind="csv_no_header")


def test_validate_file_rejects_wrong_column_count(tmp_path):
    """Gatekeeper must raise ValueError if a CSV does not match its expected column contract."""
    bad_csv = tmp_path / "bad_airports.csv"
    bad_csv.write_text("1,Only,Three\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Schema mismatch"):
        validate_file(bad_csv, expected_cols=14, file_kind="csv_no_header")