"""Run bronze -> silver -> gold on the real raw files and print gold's totals.

Uses local Spark and a throwaway warehouse; nothing is written to Databricks or
to the repo. Prints counts and totals per department only, never a supplier
name (gold has none). Also runs every query in dashboards/queries.sql against
the local gold tables, so a syntax error shows up before the dashboard is built.
Queries with QUALIFY (Databricks SQL only) are skipped.

Usage: uv run python scripts/check_gold_on_raw.py [folder]   (default: data/raw)
"""

import re
import sys
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from finpipe import gold, silver
from finpipe.bronze import load_file

QUERIES = Path(__file__).parent.parent / "dashboards" / "queries.sql"


def show(title: str, df: DataFrame, rows: int = 100) -> None:
    print(f"\n{title}")
    df.show(rows, truncate=False)


def main() -> None:
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw")
    paths = sorted(folder.glob("*.csv"))
    if not paths:
        sys.exit(f"No CSV files in {folder}")

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("check-gold")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="finpipe-gold-"))
        .config("spark.sql.session.timeZone", "Australia/Brisbane")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    for schema in ("bronze_check", "gold_check"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")

    for path in paths:
        load_file(spark, path, "bronze_check")
    contracts = silver.build_silver(spark, "bronze_check").contracts.cache()
    gold.write_gold(gold.build_gold(contracts), "gold_check")
    built = gold.read_gold(spark, "gold_check")

    show(
        "silver.contracts per department",
        contracts.groupBy("department")
        .agg(
            F.count(F.lit(1)).alias("contracts"),
            gold.money_sum(F.col("contract_value")).alias("net_value"),
        )
        .orderBy("department"),
    )

    show(
        "gold.spend_by_department_year, totals per department",
        built.spend_by_department_year.groupBy("department")
        .agg(
            F.count(F.lit(1)).alias("years"),
            F.min("financial_year").alias("first_year"),
            F.max("financial_year").alias("last_year"),
            F.sum("contracts").alias("contracts"),
            F.sum("gross_value").alias("gross_value"),
            F.sum("credits").alias("credits"),
            F.sum("net_value").alias("net_value"),
            F.sum("value_not_stated").alias("value_not_stated"),
        )
        .orderBy("department"),
    )

    show(
        "gold.spend_by_category_band, contracts and value per department and band",
        built.spend_by_category_band.groupBy(
            "department", "size_band_order", "size_band"
        )
        .agg(
            F.sum("contracts").alias("contracts"),
            F.sum("total_value").alias("total_value"),
        )
        .orderBy("department", "size_band_order"),
    )
    show(
        "gold.spend_by_category_band, categories per department",
        built.spend_by_category_band.groupBy("department", "contract_category")
        .agg(F.sum("contracts").alias("contracts"))
        .orderBy("department", "contract_category"),
    )

    show(
        "gold.procurement_method_mix, totals per department and method",
        built.procurement_method_mix.groupBy("department", "procurement_method")
        .agg(
            F.sum("contracts").alias("contracts"),
            F.sum("value").alias("value"),
            F.sum("gross_value").alias("gross_value"),
        )
        .orderBy("department", "procurement_method"),
    )
    shares = built.procurement_method_mix.agg(
        F.min("share_of_value"), F.max("share_of_value")
    ).first()
    print(f"share_of_value ranges from {shares[0]} to {shares[1]}")

    show(
        "gold.supplier_concentration, per department",
        built.supplier_concentration.groupBy("department")
        .agg(
            F.count(F.lit(1)).alias("years"),
            F.min("distinct_suppliers").alias("min_suppliers_in_a_year"),
            F.max("distinct_suppliers").alias("max_suppliers_in_a_year"),
            F.min("top_10_share_of_value").alias("min_top_10_share"),
            F.max("top_10_share_of_value").alias("max_top_10_share"),
        )
        .orderBy("department"),
    )

    checks = gold.reconcile(contracts, built)
    show("Reconciliation: gold against silver", checks)
    failed = checks.where(~F.col("matches")).count()
    print(f"Reconciliation: {'OK' if failed == 0 else f'{failed} MISMATCHED'}")

    print("\nDashboard queries (dashboards/queries.sql) on the local gold tables")
    sql = QUERIES.read_text().replace("workspace.gold.", "gold_check.")
    sql = re.sub(r"--[^\n]*", "", sql)
    for n, query in enumerate((q for q in sql.split(";") if q.strip()), start=1):
        if "QUALIFY" in query:
            # Databricks SQL only; open source Spark 4.0 can't parse it.
            print(f"  query {n}: skipped, QUALIFY runs in Databricks only")
            continue
        result = spark.sql(query)
        print(f"  query {n}: {result.count()} rows, columns {result.columns}")
        if n == 3:
            result.show(truncate=False)

    spark.stop()
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
