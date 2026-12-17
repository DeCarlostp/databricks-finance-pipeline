"""Print a short profile of each raw CSV: rows, columns, date and money samples.

Usage: uv run python scripts/profile_raw.py [folder]   (default: data/raw)
"""

import sys
from pathlib import Path

from finpipe.bronze import inspect_csv

SAMPLES = 5


def samples(values: list[str]) -> list[str]:
    """First few distinct non-empty values, kept exactly as published."""
    return list(dict.fromkeys(v for v in values if v.strip()))[:SAMPLES]


def profile(path: Path) -> None:
    raw = inspect_csv(path)
    print(f"\n=== {path.name}")
    print(f"rows: {len(raw.rows)}")
    print(f"encoding: {raw.encoding}")
    print(f"records above the header: {raw.header_index}")
    print(f"columns ({len(raw.header)}):")
    for heading, name in zip(raw.header, raw.columns, strict=True):
        print(f"  {heading!r} -> {name}")
    print("date and money samples:")
    for position, name in enumerate(raw.columns):
        if "date" in name or "value" in name:
            values = [row[position] for row in raw.rows]
            filled = sum(bool(v.strip()) for v in values)
            print(f"  {name} ({filled} filled): {samples(values)}")


def main() -> None:
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw")
    paths = sorted(folder.glob("*.csv"))
    if not paths:
        sys.exit(f"No CSV files in {folder}")
    for path in paths:
        profile(path)


if __name__ == "__main__":
    main()
