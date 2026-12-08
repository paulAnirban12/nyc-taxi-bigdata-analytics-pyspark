"""Fast pure-Python tests. Run without Java or Spark."""
import argparse
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from download_data import validate_month, sha256_file  # noqa: E402
from generate_sample import TRIPS, ZONES  # noqa: E402


def test_good_months():
    assert validate_month("2024-01") == "2024-01"
    assert validate_month("2024-12") == "2024-12"


def test_bad_months():
    for bad in ("2024-00", "2024-13", "2024-1", "1970-01", "abc", "2024-01/../../tmp"):
        try:
            validate_month(bad)
            assert False, f"Should reject {bad}"
        except argparse.ArgumentTypeError:
            pass


def test_synthetic_fixture_has_expected_rows():
    assert len(TRIPS) == 12
    assert len(ZONES) == 3
    assert all(len(row) == 5 for row in TRIPS)
    assert sum(1 for row in TRIPS if row[2] > 0 and row[3] > 0 and row[0] and row[1] and row[4]) == 8


def test_sha256(tmp_path):
    path = tmp_path / "a.txt"
    path.write_bytes(b"abc")
    assert sha256_file(path) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
