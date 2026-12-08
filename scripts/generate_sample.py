"""Generate a tiny SYNTHETIC taxi CSV for quick, offline pipeline tests.

This file does not represent actual TLC findings and MUST NOT be counted as Volume.
"""
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample"
TRIPS = [
    ("2024-01-05 08:00:00", "2024-01-05 08:19:00", 3.2, 18.0, 161),
    ("2024-01-05 08:12:00", "2024-01-05 08:42:00", 5.1, 35.0, 161),
    ("2024-01-06 13:03:00", "2024-01-06 13:24:00", 2.0, 17.0, 236),
    ("2024-01-07 19:15:00", "2024-01-07 19:44:00", 7.1, 43.0, 132),
    ("2024-01-08 21:15:00", "2024-01-08 21:40:00", 4.7, 28.5, 161),
    ("2024-01-09 08:15:00", "2024-01-09 08:40:00", 3.6, 24.0, 236),
    ("", "2024-01-11 09:40:00", 3.0, 18.0, 161),              # missing time
    ("2024-01-12 14:00:00", "2024-01-12 14:20:00", 0.0, 19.0, 161), # zero distance
    ("2024-01-13 08:00:00", "2024-01-13 08:10:00", 1.8, -3.0, 236), # invalid amount
    ("2024-01-14 12:30:00", "2024-01-14 11:30:00", 2.1, 17.0, 161),# reverse timestamps
    ("2024-02-02 10:00:00", "2024-02-02 10:20:00", 2.1, 22.0, 161),# outside Jan input
    ("2024-01-15 11:00:00", "2024-01-15 11:25:00", 4.2, 25.0, ""),# missing zone
]
ZONES = [(161, "Manhattan", "Midtown Center"), (236, "Manhattan", "Upper East Side North"), (132, "Queens", "JFK Airport")]


def main():
    SAMPLE.mkdir(parents=True, exist_ok=True)
    trip_path = SAMPLE / "yellow_tripdata_2024-01.csv"
    with trip_path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["tpep_pickup_datetime", "tpep_dropoff_datetime", "trip_distance", "total_amount", "PULocationID"])
        writer.writerows(TRIPS)
    zones_path = SAMPLE / "taxi_zone_lookup.csv"
    with zones_path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["LocationID", "Borough", "Zone"])
        writer.writerows(ZONES)
    print(f"Created {len(TRIPS)} synthetic trips: {trip_path}")
    print("Expected quality: 12 rows, 6 accepted, 6 rejected")


if __name__ == "__main__":
    main()
