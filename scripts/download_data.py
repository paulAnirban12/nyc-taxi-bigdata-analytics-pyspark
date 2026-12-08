"""Download published NYC TLC Yellow Taxi Parquet and zone CSV files.

Usage: python scripts/download_data.py --months 2024-01
"""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import re
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data" / "raw"
BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
DEFAULT_MONTHS = ["2024-01"]


def validate_month(text):
    if not re.fullmatch(r"20\d{2}-(0[1-9]|1[0-2])", text):
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM (2000-2099), received {text!r}")
    return text


def sha256_file(path):
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def download(url, destination, force=False):
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and destination.stat().st_size and not force:
        print(f"Already downloaded: {destination.name}")
        return
    temporary = destination.with_suffix(destination.suffix + ".part")
    try:
        print(f"Downloading {url}")
        with urlopen(Request(url, headers={"User-Agent": "SparkBigDataStudentProject/1.0"}), timeout=90) as response, temporary.open("wb") as out:
            while True:
                block = response.read(1024 * 1024)
                if not block:
                    break
                out.write(block)
        if temporary.stat().st_size == 0:
            raise RuntimeError(f"Empty download: {url}")
        temporary.replace(destination)
        print(f"Saved: {destination} ({destination.stat().st_size:,} bytes)")
    except (HTTPError, URLError, OSError, RuntimeError) as exc:
        temporary.unlink(missing_ok=True)
        raise RuntimeError(f"Could not download {url}: {exc}") from exc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", nargs="+", type=validate_month, default=DEFAULT_MONTHS)
    parser.add_argument("--force", action="store_true", help="Redownload even if files exist")
    args = parser.parse_args(argv)
    unique_months = sorted(set(args.months))
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    sources = {}
    for month in unique_months:
        name = f"yellow_tripdata_{month}.parquet"
        url = f"{BASE_URL}/trip-data/{name}"
        download(url, DATA_DIR / name, args.force)
        sources[name] = url
    zone_name = "taxi_zone_lookup.csv"
    zone_url = f"{BASE_URL}/misc/{zone_name}"
    download(zone_url, DATA_DIR / zone_name, args.force)
    sources[zone_name] = zone_url
    manifest = {"source": "NYC Taxi and Limousine Commission", "generated_utc": datetime.now(timezone.utc).isoformat(), "files": []}
    for name in sorted(sources):
        file = DATA_DIR / name
        manifest["files"].append({"name": name, "size_bytes": file.stat().st_size, "sha256": sha256_file(file), "source_url": sources[name]})
    (DATA_DIR / "download_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print("\nSUCCESS. Share these checksums with workers to verify that files match.")
    print("Manifest:", DATA_DIR / "download_manifest.json")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError) as error:
        sys.exit(str(error))
