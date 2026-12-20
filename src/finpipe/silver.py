"""Silver layer: conform every bronze layout to one schema and check quality.

The steps, each a function that takes and returns DataFrames:

1. ``conform``: map one bronze table's columns to the silver names and trim
   the text. Bronze is read, never changed.
2. ``parse``: turn date, money and ABN text into typed values. Text that can't
   be read becomes null here, and a rule says why.
3. ``check``: run the rules in ``finpipe.rules``. Rows with an error go to
   quarantine, the rest go to silver. Each bronze row ends up in exactly one of
   the two tables.
"""

import datetime as dt
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from finpipe import rules
from finpipe.schema import (
    COLUMN_MAPPINGS,
    CONTRACTS,
    DEPARTMENTS,
    MAPPED_COLUMNS,
    MONEY,
    QUARANTINE,
)

METADATA = ("_source_file", "_loaded_at")

# Leading and trailing whitespace, including non-breaking spaces (the Police
# file has them after "QPS") and a stray byte order mark.
_EDGE_SPACE = r"^[\s\p{Z}\x{FEFF}]+|[\s\p{Z}\x{FEFF}]+$"

# A time after the date, as Excel sometimes adds: "31/07/2024 0:00".
_TIME_SUFFIX = r"[ T]+\d{1,2}:\d{2}(:\d{2}(\.\d+)?)?(\s*[AaPp][Mm])?$"

# Every format here starts with the day or with a 4-digit year, so no text can
# match two of them with different meanings. Two-digit years are not accepted:
# "1/2/24" fails and goes to quarantine rather than being guessed.
DATE_FORMATS = (
    "d/M/yyyy",  # 9/02/2018, 31/7/2024, 10/07/2023
    "d-M-yyyy",
    "d.M.yyyy",
    "yyyy-M-d",  # 2024-07-31
    "d-MMM-yyyy",  # 31-Jul-2024
    "d MMM yyyy",  # 31 Jul 2024
    "d-MMMM-yyyy",
    "d MMMM yyyy",  # 31 July 2024
)

# After spaces and "AUD" are removed: an optional minus before or after the
# dollar sign, whole dollars (with commas every three digits, or none) and at
# most two decimals. "$1,23,4" and "12.345" don't match: they are not guessed.
_MONEY = r"^(-?)\$?(-?)(\d{1,3}(?:,\d{3})+|\d+)(\.\d{1,2})?$"


@dataclass(frozen=True)
class Silver:
    contracts: DataFrame
    quarantine: DataFrame


def clean_text(column: Column | str) -> Column:
    """Trim the ends, including non-breaking spaces. Blank becomes null."""
    trimmed = F.regexp_replace(column, _EDGE_SPACE, "")
    return F.when(trimmed != "", trimmed)


def parse_date(column: Column | str) -> Column:
    """Day-first or ISO date text to a date; null if no format fits."""
    text = F.regexp_replace(clean_text(column), _TIME_SUFFIX, "")
    return F.coalesce(
        *(F.to_date(F.try_to_timestamp(text, F.lit(f))) for f in DATE_FORMATS)
    )


def parse_money(column: Column | str) -> Column:
    """Dollar text such as " $1,666,152.52 " or "-$49,410.28" to DECIMAL(18,2).

    Brackets mean a negative amount, as in accounting: "(1,500.00)". Anything
    else that isn't plainly dollars and cents gives null.
    """
    text = F.regexp_replace(clean_text(column), r"(?i)^AUD|[\s\p{Z}]", "")
    bracketed = text.rlike(r"^\(.*\)$")
    inner = F.when(bracketed, F.regexp_replace(text, r"^\(|\)$", "")).otherwise(text)

    sign_before = F.regexp_extract(inner, _MONEY, 1)
    sign_after = F.regexp_extract(inner, _MONEY, 2)
    dollars = F.regexp_replace(F.regexp_extract(inner, _MONEY, 3), ",", "")
    cents = F.regexp_extract(inner, _MONEY, 4)
    signs = (
        bracketed.cast("int")
        + (sign_before == "-").cast("int")
        + (sign_after == "-").cast("int")
    )
    number = F.concat(F.when(signs == 1, "-").otherwise(""), dollars, cents)
    return F.when(inner.rlike(_MONEY) & (signs <= 1), number.try_cast(MONEY))


def clean_abn(column: Column | str) -> Column:
    """Remove the spaces, commas and hyphens people put inside ABNs."""
    return F.regexp_replace(clean_text(column), r"[\s\p{Z},\-]", "")


def conform(bronze: DataFrame, table: str) -> DataFrame:
    """Map one bronze table to the silver column names, as trimmed text."""
    mapping = COLUMN_MAPPINGS[table]
    source = [c for c in bronze.columns if c not in METADATA]
    mapped = [
        (clean_text(F.col(src)) if src else F.lit(None).cast("string")).alias(name)
        for name, src in ((n, mapping[n]) for n in MAPPED_COLUMNS)
    ]
    bronze_row = F.to_json(F.struct(*source), {"ignoreNullFields": "false"})
    return bronze.select(
        F.lit(DEPARTMENTS[table]).alias("department"),
        *mapped,
        *METADATA,
        F.lit(table).alias("_bronze_table"),
        # False when the layout has no ABN column at all (Housing). check()
        # also sets it to False for a file whose ABN column is always blank.
        F.lit(mapping["raw_supplier_abn"] is not None).alias("_abn_published"),
        bronze_row.alias("_bronze_row"),
        # Traces a silver or quarantine row back to its bronze row. Two rows
        # that are the same word for word in one file share a fingerprint.
        F.sha2(F.concat_ws("\n", F.lit(table), "_source_file", bronze_row), 256).alias(
            "_row_hash"
        ),
    )


def parse(conformed: DataFrame) -> DataFrame:
    """Add the typed columns: award_date, contract_value and supplier_abn."""
    return conformed.select(
        "*",
        parse_date("raw_award_date").alias("award_date"),
        parse_money("raw_contract_value").alias("contract_value"),
        clean_abn("raw_supplier_abn").alias("supplier_abn"),
    )


def brisbane_today() -> Column:
    """Today's date in Queensland, whatever the session's time zone."""
    local_now = F.current_timestamp().cast("timestamp_ntz")  # session wall clock
    return F.to_date(F.convert_timezone(None, F.lit("Australia/Brisbane"), local_now))


def abn_published_by_source() -> Column:
    """True when a source file has an ABN column with at least one value in it.

    A file whose ABN column is blank on every row publishes no ABNs, the same as
    a layout with no ABN column, so its rows get no ``missing_abn`` warning.
    """
    source = Window.partitionBy("_bronze_table", "_source_file")
    any_filled = F.max(F.col("raw_supplier_abn").isNotNull()).over(source)
    return F.col("_abn_published") & any_filled


def check(parsed: DataFrame, as_of: dt.date | None = None) -> Silver:
    """Split parsed rows into silver contracts and quarantine.

    A row with any error goes to quarantine. Duplicates are looked for only
    among the rows left, so a broken row can't push out a good copy of itself.
    The variation flags are set on the rows that end up in silver.
    """
    today = F.lit(as_of) if as_of else brisbane_today()
    parsed = parsed.withColumn("_abn_published", abn_published_by_source())
    found = parsed.withColumn(
        "quality_issues", rules.find_issues(rules.row_rules(today))
    )
    has_error = F.exists("quality_issues", lambda i: i["severity"] == rules.ERROR)
    failed = found.where(has_error)

    duplicate = found.where(~has_error).withColumn(
        "_duplicate", rules.duplicate_contract()
    )
    duplicates = duplicate.where(F.col("_duplicate").isNotNull()).withColumn(
        "quality_issues",
        F.concat(
            F.array(
                rules.issue("duplicate_contract", rules.ERROR, F.col("_duplicate"))
            ),
            "quality_issues",
        ),
    )
    passed = duplicate.where(F.col("_duplicate").isNull())

    errors = F.filter("quality_issues", lambda i: i["severity"] == rules.ERROR)
    first_error = F.try_element_at(errors, F.lit(1))
    quarantine = (
        failed.unionByName(duplicates.drop("_duplicate"))
        .withColumn("rule", first_error["rule"])
        .withColumn("severity", first_error["severity"])
        .withColumn("reason", first_error["reason"])
    )
    contracts = (
        passed.withColumnRenamed("quality_issues", "quality_warnings")
        .withColumn("is_variation_or_credit", rules.is_variation_or_credit())
        .withColumn("is_variation", rules.is_variation())
        .withColumn("is_value_not_stated", rules.is_value_not_stated())
    )
    return Silver(
        contracts=contracts.select(*CONTRACTS.fieldNames()),
        quarantine=quarantine.select(*QUARANTINE.fieldNames()),
    )


def read_bronze_tables(spark: SparkSession, bronze_schema: str) -> DataFrame:
    """Every bronze layout table that exists, conformed and stacked."""
    frames = [
        conform(spark.table(f"{bronze_schema}.{table}"), table)
        for table in DEPARTMENTS
        if spark.catalog.tableExists(f"{bronze_schema}.{table}")
    ]
    if not frames:
        raise ValueError(f"No bronze contract tables in {bronze_schema}")
    return reduce(DataFrame.unionByName, frames)


def build_silver(
    spark: SparkSession, bronze_schema: str, as_of: dt.date | None = None
) -> Silver:
    return check(parse(read_bronze_tables(spark, bronze_schema)), as_of)


def write_silver(silver: Silver, silver_schema: str) -> None:
    """Replace both silver tables. Silver is always rebuilt from bronze."""
    for frame, name in (
        (silver.contracts, "contracts"),
        (silver.quarantine, "contracts_quarantine"),
    ):
        (
            frame.write.mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{silver_schema}.{name}")
        )


def counts_by_department(
    spark: SparkSession, bronze_schema: str, silver_schema: str
) -> DataFrame:
    """Bronze, silver and quarantine row counts per department."""
    bronze = read_bronze_tables(spark, bronze_schema).groupBy("department").count()
    contracts = spark.table(f"{silver_schema}.contracts").groupBy("department").count()
    quarantine = (
        spark.table(f"{silver_schema}.contracts_quarantine")
        .groupBy("department")
        .count()
    )
    return (
        bronze.withColumnRenamed("count", "bronze")
        .join(contracts.withColumnRenamed("count", "silver"), "department", "left")
        .join(quarantine.withColumnRenamed("count", "quarantine"), "department", "left")
        .fillna(0, ["silver", "quarantine"])
        .orderBy("department")
    )
