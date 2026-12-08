"""Write a report stub with REAL calculated results; no invented numbers."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["sample", "real"], default="sample")
    args = parser.parse_args(argv)
    path = ROOT / "outputs" / args.mode
    metrics = json.loads((path / "v_evidence.json").read_text(encoding="utf-8"))
    quality = json.loads((path / "quality_report.json").read_text(encoding="utf-8"))
    tag = "SYNTHETIC TEST — NOT A REAL-WORLD FINDING" if args.mode == "sample" else "OFFICIAL HISTORICAL TLC DATA"
    report = f"""# NYC Taxi Data: Computed Findings

> **{tag}**. Generated automatically {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}. Verify the output and add your own interpretation before submitting.

## Study question
When and where are NYC yellow taxis most in demand, and what are the limitations of the raw data?

## Volume
- Input trip files: {', '.join(quality['input_files'])}
- Total records scanned: **{quality['raw_rows']:,}**
- Total trip file bytes: **{quality['input_parquet_or_csv_bytes']:,}**

## Variety
- Source formats: **{metrics['variety']['trip_format']} + CSV**
- Join: **PULocationID = LocationID** to identify taxi zones and boroughs.

## Veracity
- Valid records (per project rules): **{quality['valid_rows']:,}**
- Rejected unique records: **{quality['rejected_rows']:,} ({quality['rejected_percent']}%)**
- Quality counts can overlap; do not add them together.
- Rules: {', '.join(metrics['veracity']['rules'])}

## Value
- Highest-volume pickup hour: **{metrics['value']['peak_hour']}** (0–23)
- Busiest pickup borough: **{metrics['value']['busiest_borough']}**
- See charts and reports in `outputs/{args.mode}/charts/` for details.

## Variability
- Hours represented: {metrics['variability']['hourly_buckets']}
- Weekday categories represented: {metrics['variability']['weekday_buckets']}
- Month categories represented: {metrics['variability']['monthly_buckets']}

## Velocity
This batch analysis **does not** demonstrate live velocity. Run `scripts/velocity_replay.py` for an *optional* historical-data replay and label it simulated streaming.

## What our findings mean (team fills this in)
- Which hours are busiest, and why might that be?
- How does demand differ between weekdays and weekends?
- Which data-quality checks removed the most rows, and are these rules defensible?

## Limitations
- Historical dataset, not real-time demand or causal explanation.
- The Spark cluster uses identical local data files on each machine, not HDFS.
- Quality filters are research choices and may exclude genuine edge cases.
- Average total amount is not driver income or profit.
"""
    (path / "FINDINGS.md").write_text(report, encoding="utf-8")
    print("Wrote", path / "FINDINGS.md")


if __name__ == "__main__":
    main()
