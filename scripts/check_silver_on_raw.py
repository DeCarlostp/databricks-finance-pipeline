"""Check the silver layer's assumptions against the real raw files.

Runs bronze and silver with local Spark on the CSVs in data/raw, in a
throwaway warehouse, and prints what to compare with the PR's assumption list.
Nothing is written to Databricks or to the repo.

Usage: uv run python scripts/check_silver_on_raw.py [folder]   (default: data/raw)

Only shapes and counts are printed for ABNs, and no supplier names, because
some suppliers are sole traders.
"""

import re
import sys
import tempfile
from collections import Counter
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from finpipe import silver
from finpipe.bronze import inspect_csv, load_file
from finpipe.schema import COLUMN_MAPPINGS

SAMPLES = 15


def shape(text: str | None) -> str:
    """'31/7/2024' -> '99/9/9999', so formats can be counted without values."""
    if text is None:
        return "(blank)"
    return re.sub(r"[A-Za-z]", "a", re.sub(r"\d", "9", text))


def show_counter(title: str, counter: Counter) -> None:
    print(f"  {title}:")
    if not counter:
        print("    (none)")
    for value, n in counter.most_common(SAMPLES):
        print(f"    {n:>6}  {value!r}")
    if len(counter) > SAMPLES:
        print(f"    ... and {len(counter) - SAMPLES} more")


def main() -> None:
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw")
    paths = sorted(folder.glob("*.csv"))
    if not paths:
        sys.exit(f"No CSV files in {folder}")

    warehouse = tempfile.mkdtemp(prefix="finpipe-check-")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("check-silver")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.session.timeZone", "Australia/Brisbane")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze_check")

    print("A1. Every file matches a known layout and every mapped column exists")
    for path in paths:
        result = load_file(spark, path, "bronze_check")
        table = result.table.split(".")[-1]
        missing = [
            c
            for c in COLUMN_MAPPINGS[table].values()
            if c and c not in inspect_csv(path).columns
        ]
        print(f"  {path.name} -> {table}; missing mapped columns: {missing or 'none'}")

    parsed = silver.parse(silver.read_bronze_tables(spark, "bronze_check")).cache()
    built = silver.check(parsed)

    for department in sorted(
        r[0] for r in parsed.select("department").distinct().collect()
    ):
        rows = parsed.where(F.col("department") == department).collect()
        print(f"\n=== {department}: {len(rows)} rows")

        print("A2. Award date formats (digits shown as 9, letters as a)")
        show_counter(
            "all award dates", Counter(shape(r["raw_award_date"]) for r in rows)
        )
        show_counter(
            "award dates that did NOT parse",
            Counter(r["raw_award_date"] for r in rows if r["award_date"] is None),
        )

        print("A3. Contract value formats")
        show_counter(
            "all values", Counter(shape(r["raw_contract_value"]) for r in rows)
        )
        show_counter(
            "values that did NOT parse",
            Counter(
                r["raw_contract_value"] for r in rows if r["contract_value"] is None
            ),
        )
        negative = sum(1 for r in rows if (r["contract_value"] or 0) < 0)
        zero = sum(1 for r in rows if r["contract_value"] == 0)
        print(
            f"  negative values (kept, flagged is_variation_or_credit): {negative}; "
            f"zero values (kept, warned value_not_stated): {zero}"
        )

        print("A4. Contract IDs")
        ids = Counter(r["contract_id"] for r in rows if r["contract_id"])
        versions: dict[str, set] = {}
        for r in rows:
            if r["contract_id"]:
                versions.setdefault(r["contract_id"], set()).add(
                    (r["award_date"], r["contract_value"])
                )
        print(
            f"  filled: {sum(ids.values())}; repeated IDs: "
            f"{sum(1 for n in ids.values() if n > 1)}; of those, with more than "
            f"one value or date (is_variation): "
            f"{sum(1 for v in versions.values() if len(v) > 1)}"
        )

        print("A5. Supplier ABNs (shapes only)")
        show_counter(
            "raw ABN shapes", Counter(shape(r["raw_supplier_abn"]) for r in rows)
        )

        print("A6. Limited tender reason and category filled")
        for column in (
            "procurement_method",
            "limited_tender_reason",
            "contract_category",
        ):
            print(f"  {column}: {sum(1 for r in rows if r[column])}")

        print("A7. Text with non-breaking spaces left after trimming (should be 0)")
        nbsp = sum(
            1
            for r in rows
            for c in ("agency", "supplier_name", "description")
            if r[c] and (r[c][0] == "\u00a0" or r[c][-1] == "\u00a0")
        )
        print(f"  {nbsp}")

    police = "bronze_check.contracts_police"
    if spark.catalog.tableExists(police):
        print("\nA8. Police columns with no heading (not mapped; should be empty)")
        df = spark.table(police)
        for c in ("unnamed_26", "unnamed_27", "unnamed_28", "unnamed_29"):
            print(f"  {c}: {df.where(F.col(c).isNotNull()).count()} filled")

    print("\nA5. ABNs published per source file (no per-row warning when not)")
    published = parsed.select(
        "_source_file", silver.abn_published_by_source().alias("published")
    ).distinct()
    for r in published.orderBy("_source_file").collect():
        name = r["_source_file"].rsplit("/", 1)[-1]
        print(f"  {name}: {'published' if r['published'] else 'ABN not published'}")

    print("\nA9. Counts: bronze = silver + quarantine")
    bronze_n = parsed.count()
    silver_n, quarantine_n = built.contracts.count(), built.quarantine.count()
    print(
        f"  bronze {bronze_n}, silver {silver_n}, quarantine {quarantine_n}: "
        f"{'OK' if bronze_n == silver_n + quarantine_n else 'MISMATCH'}"
    )
    built.quarantine.groupBy("department", "rule").count().orderBy(
        "department", "rule"
    ).show(100, truncate=False)
    print("Flags on rows kept in silver:")
    built.contracts.groupBy("department").agg(
        F.sum(F.col("is_variation_or_credit").cast("int")).alias("credits"),
        F.sum(F.col("is_variation").cast("int")).alias("variations"),
        F.sum(F.col("is_value_not_stated").cast("int")).alias("value_not_stated"),
    ).orderBy("department").show(truncate=False)
    print("Warnings kept in silver:")
    built.contracts.select(
        "department", F.explode("quality_warnings").alias("w")
    ).groupBy("department", "w.rule").count().orderBy("department", "rule").show(
        100, truncate=False
    )

    spark.stop()


if __name__ == "__main__":
    main()
