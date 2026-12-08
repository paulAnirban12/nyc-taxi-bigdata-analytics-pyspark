"""Create professional PNG charts from driver-side Spark summary CSVs (not raw trip data)."""
import argparse
import csv
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
NAVY = "#173b5f"
TEAL = "#008f8c"


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"Run scripts/analyze.py first; missing: {path}")
    with path.open("r", newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def save_bar(labels, values, title, xlabel, output, rotate=False):
    fig, ax = plt.subplots(figsize=(11, 5.4))
    bars = ax.bar(labels, values, color=TEAL)
    ax.set_title(title, fontsize=17, fontweight="bold", color=NAVY, pad=18)
    ax.set_ylabel("Number of trips")
    ax.set_xlabel(xlabel)
    ax.grid(axis="y", alpha=0.18)
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    if rotate:
        ax.tick_params(axis="x", labelrotation=35)
    for bar, val in zip(bars, values):
        ax.annotate(f"{val:,}", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    xytext=(0, 4), textcoords="offset points", ha="center", fontsize=8)
    fig.tight_layout()
    fig.savefig(output, dpi=160, bbox_inches="tight")
    plt.close(fig)
    print("Saved", output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["sample", "real"], default="sample")
    args = parser.parse_args(argv)
    root = ROOT / "outputs" / args.mode
    charts = root / "charts"
    charts.mkdir(parents=True, exist_ok=True)
    for filename, label_col, xlab, title, output in [
        ("hourly_demand.csv", "pickup_hour", "Pickup hour (0–23)", "Taxi Trips by Pickup Hour", "hourly_demand.png"),
        ("weekday_demand.csv", "weekday_name", "Day of Week", "Taxi Trips by Weekday", "weekday_demand.png"),
        ("monthly_summary.csv", "month", "Month", "Taxi Trips by Month", "monthly_demand.png"),
        ("borough_demand.csv", "borough_name", "Pickup Borough", "Taxi Trips by Borough", "borough_demand.png"),
    ]:
        rows = read_csv(root / filename)
        if not rows:
            print("Skipping empty summary:", filename)
            continue
        save_bar([row[label_col] for row in rows], [int(row["trips"]) for row in rows],
                 title, xlab, charts / output, rotate=(len(rows) > 6))
    print("Chart creation complete:", charts)


if __name__ == "__main__":
    main()
