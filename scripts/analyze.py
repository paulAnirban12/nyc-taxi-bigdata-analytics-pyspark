"""NYC Taxi Big Data V's: Spark DataFrame analysis and reproducible evidence.

Beginner-friendly design:
* Runs with spark-submit both locally and on a standalone cluster.
* DataFrames do the large computations; only tiny summaries reach the driver.
* Reads file:/// URLs: for a CLUSTER, mirror the SAME paths/data on each machine.
* Writes only small CSV/JSON summaries to the driver's local outputs folder.
* No HDFS, paid cloud service, ML training, or external database required.

Examples:
    spark-submit --master local[2] scripts/analyze.py --mode sample
    spark-submit --master local[2] scripts/analyze.py --mode real
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
REQUIRED_COLS = (
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance",
    "total_amount", "PULocationID",
)


def input_paths(root: Path, mode: str):
    folder = root / "data" / ("sample" if mode == "sample" else "raw")
    ext = "csv" if mode == "sample" else "parquet"
    files = sorted(folder.glob(f"yellow_tripdata_20??-??.{ext}"))
    lookup = folder / "taxi_zone_lookup.csv"
    if not files:
        raise FileNotFoundError(f"No taxi {ext} files in {folder}. Run scripts/" +
                                ("generate_sample.py" if mode == "sample" else "download_data.py"))
    if not lookup.is_file():
        raise FileNotFoundError(f"Zone lookup not found: {lookup}")
    months = []
    for file in files:
        match = re.search(r"yellow_tripdata_(\d{4}-\d{2})\.", file.name)
        if not match:
            raise ValueError(f"Cannot identify month: {file.name}")
        months.append(match.group(1))
    return files, lookup, months


def quality_conditions():
    """Named, transparent data-quality rules. Some individual categories overlap."""
    pickup = F.col("pickup")
    dropoff = F.col("dropoff")
    return {
        "missing_timestamp": pickup.isNull() | dropoff.isNull(),
        "invalid_distance": F.col("trip_miles").isNull() | (F.col("trip_miles") <= 0),
        "invalid_charge": F.col("charge_usd").isNull() | (F.col("charge_usd") <= 0),
        "invalid_duration": pickup.isNotNull() & dropoff.isNotNull() & (dropoff <= pickup),
        "missing_pickup_zone": F.col("pickup_zone_id").isNull() | (F.col("pickup_zone_id") <= 0),
    }


def build_labeled_trips(raw, months):
    """Normalize the actual TLC Parquet schema or the equivalent sample CSV."""
    missing = [c for c in REQUIRED_COLS if c not in raw.columns]
    if missing:
        raise ValueError(f"Missing expected taxi fields: {missing}; found: {raw.columns}")
    normal = raw.select(
        F.to_timestamp(F.col("tpep_pickup_datetime")).alias("pickup"),
        F.to_timestamp(F.col("tpep_dropoff_datetime")).alias("dropoff"),
        F.col("trip_distance").cast("double").alias("trip_miles"),
        F.col("total_amount").cast("double").alias("charge_usd"),
        F.col("PULocationID").cast("int").alias("pickup_zone_id"),
    )
    conditions = quality_conditions()
    conditions["outside_selected_months"] = (
        F.col("pickup").isNotNull()
        & ~F.date_format(F.col("pickup"), "yyyy-MM").isin(*months)
    )
    for name, condition in conditions.items():
        normal = normal.withColumn(name, F.coalesce(condition, F.lit(False)))
    invalid = None
    for name in conditions:
        invalid = F.col(name) if invalid is None else invalid | F.col(name)
    return normal.withColumn("is_invalid", invalid), list(conditions)


def quality_report(labeled, names):
    expressions = [
        F.count(F.lit(1)).alias("raw_rows"),
        F.sum(F.when(F.col("is_invalid"), 1).otherwise(0)).alias("rejected_rows"),
    ]
    expressions += [F.sum(F.when(F.col(name), 1).otherwise(0)).alias(name) for name in names]
    row = labeled.agg(*expressions).first().asDict()
    counts = {key: int(value or 0) for key, value in row.items()}
    counts["valid_rows"] = counts["raw_rows"] - counts["rejected_rows"]
    counts["rejected_percent"] = round(100 * counts["rejected_rows"] / counts["raw_rows"], 2) if counts["raw_rows"] else 0.0
    counts["note"] = "Individual issue counts may overlap; rejected_rows counts unique rejected records. Checks are explicit project assumptions, not fraud detection."
    return counts


def write_small_csv(path, frame, columns):
    """Transfer ONLY small grouped result rows to the driver (never the raw trip rows)."""
    rows = frame.collect()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(columns)
        for row in rows:
            data = row.asDict(recursive=True)
            writer.writerow([data.get(column) for column in columns])
    print(f"Saved {path.name}: {len(rows)} summarized rows", flush=True)
    return [row.asDict(recursive=True) for row in rows]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["sample", "real"], default="sample",
                        help="Sample uses synthetic CSV; real uses official TLC Parquet")
    parser.add_argument("--root", type=Path, default=ROOT,
                        help="Project folder; same absolute path needed on all cluster nodes")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    trip_files, zones_file, months = input_paths(root, args.mode)
    output = root / "outputs" / args.mode
    output.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()

    spark = SparkSession.builder.appName("NYC_Taxi_BigData_Vs").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    print("Spark version:", spark.version)
    print("Spark master:", spark.sparkContext.master)
    print("Input months:", ", ".join(months))
    print("Input location:", trip_files[0].parent)

    try:
        uris = [path.as_uri() for path in trip_files]
        if args.mode == "sample":
            source = spark.read.option("header", "true").csv(uris)
        else:
            source = spark.read.parquet(*uris)
        labeled, names = build_labeled_trips(source, months)
        labeled.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            quality = quality_report(labeled, names)
            quality.update({
                "mode": args.mode,
                "months": months,
                "input_parquet_or_csv_bytes": sum(p.stat().st_size for p in trip_files),
                "lookup_csv_bytes": zones_file.stat().st_size,
                "input_files": [p.name for p in trip_files],
            })
            (output / "quality_report.json").write_text(json.dumps(quality, indent=2), encoding="utf-8")
            print("Quality:", json.dumps(quality, indent=2))

            # Transform, do not use Pandas on millions of rows.
            clean = (labeled.filter(~F.col("is_invalid"))
                     .select("pickup", "dropoff", "trip_miles", "charge_usd", "pickup_zone_id")
                     .withColumn("month", F.date_format("pickup", "yyyy-MM"))
                     .withColumn("pickup_hour", F.hour("pickup"))
                     .withColumn("weekday_index", F.dayofweek("pickup"))
                     .withColumn("weekday_name", F.date_format("pickup", "E")))
            clean.persist(StorageLevel.MEMORY_AND_DISK)
            try:
                monthly = clean.groupBy("month").agg(
                    F.count("*").alias("trips"),
                    F.round(F.avg("trip_miles"), 2).alias("avg_miles"),
                    F.round(F.avg("charge_usd"), 2).alias("avg_charge_usd"),
                    F.round(F.sum("charge_usd"), 2).alias("sum_charges_usd"),
                ).orderBy("month")
                monthly_rows = write_small_csv(output / "monthly_summary.csv", monthly,
                                                ["month", "trips", "avg_miles", "avg_charge_usd", "sum_charges_usd"])

                hourly = clean.groupBy("pickup_hour").agg(
                    F.count("*").alias("trips"),
                    F.round(F.avg("charge_usd"), 2).alias("avg_charge_usd"),
                ).orderBy("pickup_hour")
                hourly_rows = write_small_csv(output / "hourly_demand.csv", hourly,
                                               ["pickup_hour", "trips", "avg_charge_usd"])

                weekdays = clean.groupBy("weekday_index", "weekday_name").agg(
                    F.count("*").alias("trips")
                ).orderBy("weekday_index")
                weekday_rows = write_small_csv(output / "weekday_demand.csv", weekdays,
                                                ["weekday_index", "weekday_name", "trips"])

                # Variety: use a CSV reference table together with the Parquet trip table.
                zones = (spark.read.option("header", "true").csv(zones_file.as_uri())
                         .select(F.col("LocationID").cast("int").alias("zone_id"),
                                 F.col("Borough").alias("borough"),
                                 F.col("Zone").alias("zone")))
                enriched = clean.join(F.broadcast(zones), clean.pickup_zone_id == zones.zone_id, "left")
                borough_summary = (enriched
                                   .withColumn("borough_name", F.coalesce("borough", F.lit("Unknown")))
                                   .groupBy("borough_name")
                                   .agg(F.count("*").alias("trips"), F.round(F.avg("charge_usd"), 2).alias("avg_charge_usd"))
                                   .orderBy(F.desc("trips")))
                borough_rows = write_small_csv(output / "borough_demand.csv", borough_summary,
                                                ["borough_name", "trips", "avg_charge_usd"])
                zone_summary = (enriched
                                .withColumn("zone_name", F.coalesce("zone", F.lit("Unknown")))
                                .groupBy("pickup_zone_id", "zone_name")
                                .agg(F.count("*").alias("trips"))
                                .orderBy(F.desc("trips"))
                                .limit(15))
                write_small_csv(output / "top_15_pickup_zones.csv", zone_summary,
                                ["pickup_zone_id", "zone_name", "trips"])
            finally:
                clean.unpersist()
        finally:
            labeled.unpersist()

        evidence = {
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "source_type": "synthetic sample (NOT real findings)" if args.mode == "sample" else "NYC TLC Yellow Taxi trips (historical)",
            "spark_master": spark.sparkContext.master,
            "spark_version": spark.version,
            "processing_seconds_approx": round(time.perf_counter() - started, 2),
            "volume": {"record_count": quality["raw_rows"], "source_files": quality["input_files"], "trip_file_bytes": quality["input_parquet_or_csv_bytes"]},
            "variety": {"trip_format": "CSV (synthetic)" if args.mode == "sample" else "Parquet", "lookup_format": "CSV", "joined_on": "PULocationID = LocationID"},
            "veracity": {"invalid_records": quality["rejected_rows"], "valid_records": quality["valid_rows"], "reject_rate_percent": quality["rejected_percent"], "rules": names},
            "value": {
                "peak_hour": max(hourly_rows, key=lambda r: r["trips"])["pickup_hour"] if hourly_rows else None,
                "busiest_borough": borough_rows[0]["borough_name"] if borough_rows else None,
            },
            "variability": {"hourly_buckets": len(hourly_rows), "weekday_buckets": len(weekday_rows), "monthly_buckets": len(monthly_rows)},
            "velocity": "Not demonstrated by the batch job; run optional historical file-replay separately. NOT live streaming.",
            "limitations": ["Historical records, not a current demand forecast", "Local mirrored files are not a distributed filesystem", "Validation rules are simplifying assumptions", "Taxi-zone names depend on the official lookup"]
        }
        (output / "v_evidence.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
        print("\nSUCCESS. All small reports saved on the driver:", output, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
