"""Print local input file sizes and SHA256 hashes. Run on EVERY cluster computer."""
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    for kind in ("raw", "sample"):
        folder = ROOT / "data" / kind
        print(f"\n{kind.upper()} data in {folder}")
        files = [p for p in sorted(folder.glob("*")) if p.is_file() and p.suffix in (".parquet", ".csv")]
        if not files:
            print("  (none)")
        for path in files:
            h = hashlib.sha256()
            with path.open("rb") as f:
                for block in iter(lambda: f.read(1024 * 1024), b""):
                    h.update(block)
            print(f"  {path.name:<40} {path.stat().st_size:>12,} bytes  SHA256 {h.hexdigest()}")
    print("\nFor a mirrored-file Spark cluster, RAW hashes must match on every machine.")


if __name__ == "__main__":
    main()
