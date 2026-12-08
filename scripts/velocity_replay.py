"""OPTIONAL Spark Structured Streaming demo using staged historical/synthetic CSV files.

This is NOT a live taxi feed. Run locally on the master for simplicity:
    spark-submit --master local[2] scripts/velocity_replay.py --reset

For true real-time ingestion, a message broker / event source would be required.
"""
import argparse
import csv
from pathlib import Path
import shutil
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = Path(__file__).resolve().parents[1]
STAGE = ROOT / "outputs" / "velocity_staging"
CHECKPOINT = ROOT / "outputs" / "velocity_checkpoint"
OUTPUT = ROOT / "outputs" / "velocity_microbatches.csv"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset", action="store_true", help="Clear previous demo checkpoint and staged files")
    args = parser.parse_args(argv)
    source = ROOT / "data" / "sample" / "yellow_tripdata_2024-01.csv"
    if not source.exists():
        raise FileNotFoundError("Run: python scripts/generate_sample.py")
    if args.reset:
        for path in (STAGE, CHECKPOINT):
            if path.exists():
                shutil.rmtree(path)
        OUTPUT.unlink(missing_ok=True)
    if STAGE.exists() or CHECKPOINT.exists():
        raise RuntimeError("Demo already staged; rerun with --reset for a fresh simulation")
    STAGE.mkdir(parents=True)
    CHECKPOINT.mkdir(parents=True)
    with source.open("r", encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))[:12]
    fields = ["tpep_pickup_datetime", "total_amount"]
    # Three existing historical batches. This simulates arrivals; no wall-clock delay.
    for n in range(3):
        path = STAGE / f"arrival_{n+1:02d}.csv"
        with path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows[n*4:(n+1)*4])
    schema = T.StructType([
        T.StructField("tpep_pickup_datetime", T.StringType(), True),
        T.StructField("total_amount", T.DoubleType(), True),
    ])
    spark = SparkSession.builder.appName("Taxi_Historical_Velocity_Replay").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        stream = (spark.readStream.schema(schema).option("header", "true")
                  .option("maxFilesPerTrigger", 1).csv(STAGE.as_uri()))
        with OUTPUT.open("w", newline="", encoding="utf-8") as handle:
            csv.writer(handle).writerow(["microbatch_id", "records", "positive_charge_records"])

        def on_batch(batch_df, batch_id):
            row = batch_df.agg(F.count("*").alias("records"),
                               F.sum(F.when(F.col("total_amount") > 0, 1).otherwise(0)).alias("positive")).first()
            with OUTPUT.open("a", newline="", encoding="utf-8") as handle:
                csv.writer(handle).writerow([int(batch_id), int(row["records"]), int(row["positive"] or 0)])
            print(f"SIMULATED microbatch {batch_id}: {row['records']} records", flush=True)

        query = (stream.writeStream.foreachBatch(on_batch)
                 .option("checkpointLocation", CHECKPOINT.as_uri())
                 .trigger(availableNow=True).start())
        query.awaitTermination()
        print("Simulated historical microbatch results:", OUTPUT)
        print("DO NOT describe these test files as a live data feed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
