"""Export a SMALL, real-data-only portfolio snapshot into tracked docs/results.

Run only after you have verified the official TLC analysis output.
"""
import argparse
import json
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "outputs" / "real"
TARGET = ROOT / "docs" / "results"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-real", action="store_true", help="Confirm official TLC real-data outputs were validated")
    args = parser.parse_args(argv)
    if not args.confirm_real:
        parser.error("Explicitly pass --confirm-real after reviewing your real-data outputs")
    report_file = SOURCE / "quality_report.json"
    if not report_file.exists():
        parser.error("Run the actual official TLC analysis first; quality_report.json was not found")
    report = json.loads(report_file.read_text(encoding="utf-8"))
    if report.get("mode") != "real" or not report.get("raw_rows", 0):
        parser.error("Results are not verified real-mode output; refusing to publish")
    TARGET.mkdir(parents=True, exist_ok=True)
    files = ["quality_report.json", "v_evidence.json", "monthly_summary.csv", "hourly_demand.csv",
             "weekday_demand.csv", "borough_demand.csv", "top_15_pickup_zones.csv", "FINDINGS.md"]
    for name in files:
        file = SOURCE / name
        if file.exists():
            shutil.copy2(file, TARGET / name)
            print("Copied", name)
    charts = SOURCE / "charts"
    if charts.exists():
        destination = TARGET / "charts"
        destination.mkdir(parents=True, exist_ok=True)
        for file in sorted(charts.glob("*.png")):
            shutil.copy2(file, destination / file.name)
            print("Copied charts/" + file.name)
    print("Finished. Inspect docs/results BEFORE committing to GitHub.")


if __name__ == "__main__":
    main()
