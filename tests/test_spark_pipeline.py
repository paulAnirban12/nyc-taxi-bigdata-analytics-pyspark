"""Optional integration test: requires an installed Java + PySpark 3.5.3."""
import sys
from pathlib import Path

import pytest
pyspark = pytest.importorskip("pyspark")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from analyze import build_labeled_trips, quality_report  # noqa: E402
from generate_sample import TRIPS  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("TaxiProjectTests")
               .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_quality_flags_are_distinct_and_counts_correct(spark):
    names = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "total_amount", "PULocationID"]
    # Spark infers a consistent simple schema after converting the fixture to strings.
    rows = [tuple(None if v == "" else str(v) for v in values) for values in TRIPS]
    input_data = spark.createDataFrame(rows, names)
    labeled, flags = build_labeled_trips(input_data, ["2024-01"])
    counts = quality_report(labeled, flags)
    assert counts["raw_rows"] == 12
    assert counts["valid_rows"] == 6
    assert counts["rejected_rows"] == 6
    assert counts["missing_timestamp"] == 1
    assert counts["invalid_distance"] == 1
    assert counts["invalid_charge"] == 1
    assert counts["invalid_duration"] == 1
    assert counts["outside_selected_months"] == 1
    assert counts["missing_pickup_zone"] == 1
