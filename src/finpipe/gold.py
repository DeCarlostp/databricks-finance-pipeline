"""Gold layer: reporting tables built from ``silver.contracts``.

Every function takes the silver contracts DataFrame and returns one gold table.
Gold never reads bronze or quarantine, and no gold table has a supplier name:
some suppliers are sole traders, so suppliers are only ever counted.

How silver's special values are treated:

- A negative value (``is_variation_or_credit``) is a credit or a variation that
  reduced a contract. It is added into net totals and shown in its own
  ``credits`` column and ``Credit`` size band.
- A $0 value (``is_value_not_stated``) is usually a standing offer arrangement.
  The row counts as a contract, but never in an average, and it has its own
  ``Value not stated`` size band.
- Shares of value are shares of gross value (positive values only). A share
  of a net total can go past 100% or below 0% when a year has large credits.
"""

from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from finpipe.schema import MONEY

SHARE = DecimalType(5, 4)  # 0.1234 is 12.34%

NOT_STATED_CATEGORY = "Not stated"
NOT_PUBLISHED_METHOD = "Not published"

# Size bands in the order a report shows them. Each band holds values from its
# lower bound (included) up to the next band's lower bound.
SIZE_BANDS = (
    "Credit",
    "Value not stated",
    "Under $10k",
    "$10k-100k",
    "$100k-1M",
    "$1M-10M",
    "$10M+",
)
_BAND_LOWER_BOUNDS = (
    ("$10M+", 10_000_000),
    ("$1M-10M", 1_000_000),
    ("$100k-1M", 100_000),
    ("$10k-100k", 10_000),
)

# Spellings seen in the real files, lower-cased, mapped to one label. Anything
# else ("N/A", "Limited Market") is kept as published rather than guessed.
_METHODS = {
    "open": "Open",
    "select": "Selective",
    "selective": "Selective",
    "limited": "Limited",
}


# Functions, not module constants: a Column needs a running Spark session.
def _value() -> Column:
    return F.col("contract_value")


def _gross() -> Column:
    """The value when it is positive, otherwise null."""
    return F.when(_value() > 0, _value())


def _credit() -> Column:
    return F.col("is_variation_or_credit")


def _not_stated() -> Column:
    return F.col("is_value_not_stated")


@dataclass(frozen=True)
class Gold:
    spend_by_department_year: DataFrame
    spend_by_category_band: DataFrame
    procurement_method_mix: DataFrame
    supplier_concentration: DataFrame


TABLES = tuple(Gold.__dataclass_fields__)


# --- column helpers ---------------------------------------------------------


def financial_year(date: Column | str) -> Column:
    """Queensland financial year (1 July to 30 June) as "2023-24"."""
    date = F.col(date) if isinstance(date, str) else date
    start = F.when(F.month(date) >= 7, F.year(date)).otherwise(F.year(date) - 1)
    return F.format_string("%d-%02d", start, (start + 1) % 100)


def size_band() -> Column:
    """The band for one contract value. Uses silver's flags for credits and $0."""
    band = F.when(_credit(), "Credit").when(_not_stated(), "Value not stated")
    for label, lower in _BAND_LOWER_BOUNDS:
        band = band.when(_value() >= lower, label)
    return band.otherwise("Under $10k")


def size_band_order(band: Column) -> Column:
    """1 for Credit up to 7 for $10M+, so a chart can sort the bands."""
    order = F.when(band == SIZE_BANDS[0], 1)
    for i, label in enumerate(SIZE_BANDS[1:], start=2):
        order = order.when(band == label, i)
    return order


def contract_category_label(column: Column | str = "contract_category") -> Column:
    return F.coalesce(F.col(column), F.lit(NOT_STATED_CATEGORY))


def procurement_method_label(column: Column | str = "procurement_method") -> Column:
    """Merge spellings that differ only in case or "Select"/"Selective"."""
    raw = F.col(column) if isinstance(column, str) else column
    lower = F.lower(raw)
    label = F.when(raw.isNull(), NOT_PUBLISHED_METHOD)
    for spelling, name in _METHODS.items():
        label = label.when(lower == spelling, name)
    return label.otherwise(raw)


def money_sum(value: Column) -> Column:
    """Sum as DECIMAL(18,2), 0.00 when there is nothing to add."""
    return F.coalesce(F.sum(value), F.lit(0)).cast(MONEY)


def share(part: Column, whole: Column) -> Column:
    """part / whole as DECIMAL(5,4), rounded half up; null when whole is 0."""
    ratio = part.cast("decimal(28,2)") / whole.cast("decimal(28,2)")
    return F.when(whole != 0, F.round(ratio, 4)).cast(SHARE)


# --- gold tables ------------------------------------------------------------


def spend_by_department_year(contracts: DataFrame) -> DataFrame:
    """Contracts and spend per department and financial year.

    net_value = gross_value + credits. value_not_stated counts the $0 rows,
    which are in ``contracts`` but add nothing to the values.
    """
    return (
        contracts.groupBy(
            "department", financial_year("award_date").alias("financial_year")
        )
        .agg(
            F.count(F.lit(1)).alias("contracts"),
            money_sum(_gross()).alias("gross_value"),
            money_sum(F.when(_credit(), _value())).alias("credits"),
            money_sum(_value()).alias("net_value"),
            F.count_if(_not_stated()).alias("value_not_stated"),
        )
        .orderBy("department", "financial_year")
    )


def spend_by_category_band(contracts: DataFrame) -> DataFrame:
    """Contracts and value per department, category and size band.

    average_value leaves out $0 rows, so it is null for "Value not stated".
    """
    band = size_band()
    return (
        contracts.groupBy(
            "department",
            contract_category_label().alias("contract_category"),
            band.alias("size_band"),
            size_band_order(band).alias("size_band_order"),
        )
        .agg(
            F.count(F.lit(1)).alias("contracts"),
            money_sum(_value()).alias("total_value"),
            F.round(F.avg(F.when(~_not_stated(), _value())), 2)
            .cast(MONEY)
            .alias("average_value"),
        )
        .orderBy("department", "contract_category", "size_band_order")
    )


def procurement_method_mix(contracts: DataFrame) -> DataFrame:
    """Contracts and value per procurement method, with shares of the year.

    value is net, so the table adds up to silver. share_of_value is the
    method's share of the year's gross_value. Shares are of every contract in
    the department's year, including those whose method is not published.

    Coverage: most rows don't publish a method (8,123 of 8,579 in the raw
    files, 94.7%). The "Not published" row's share_of_contracts is the part of
    the year with no method; read every other share next to it. See
    docs/DECISIONS.md, "How much of the data has a procurement method".
    """
    year = Window.partitionBy("department", "financial_year")
    return (
        contracts.groupBy(
            "department",
            financial_year("award_date").alias("financial_year"),
            procurement_method_label().alias("procurement_method"),
        )
        .agg(
            F.count(F.lit(1)).alias("contracts"),
            money_sum(_value()).alias("value"),
            money_sum(_gross()).alias("gross_value"),
        )
        .withColumn(
            "share_of_contracts",
            share(F.col("contracts"), F.sum("contracts").over(year)),
        )
        .withColumn(
            "share_of_value",
            share(F.col("gross_value"), F.sum("gross_value").over(year)),
        )
        .orderBy("department", "financial_year", "procurement_method")
    )


def supplier_key(column: Column | str = "supplier_name") -> Column:
    """Upper case, single spaces: "Acme  pty ltd" and "ACME PTY LTD" match."""
    return F.upper(F.regexp_replace(F.col(column), r"\s+", " "))


def supplier_concentration(contracts: DataFrame, top: int = 10) -> DataFrame:
    """How much of each department's yearly gross spend went to its top suppliers.

    Suppliers are matched on name (upper case, spaces collapsed): most sources
    publish no ABN. Names are used inside this function only; the result has
    counts and a share. A supplier with only credits or $0 contracts still
    counts in distinct_suppliers.
    """
    per_supplier = contracts.groupBy(
        "department",
        financial_year("award_date").alias("financial_year"),
        supplier_key().alias("_supplier"),
    ).agg(money_sum(_gross()).alias("_value"))
    rank = Window.partitionBy("department", "financial_year").orderBy(
        F.desc("_value"), "_supplier"
    )
    return (
        per_supplier.withColumn("_rank", F.row_number().over(rank))
        .groupBy("department", "financial_year")
        .agg(
            F.count(F.lit(1)).alias("distinct_suppliers"),
            share(
                F.sum(F.when(F.col("_rank") <= top, F.col("_value"))),
                F.sum("_value"),
            ).alias(f"top_{top}_share_of_value"),
        )
        .orderBy("department", "financial_year")
    )


def build_gold(contracts: DataFrame) -> Gold:
    return Gold(
        spend_by_department_year=spend_by_department_year(contracts),
        spend_by_category_band=spend_by_category_band(contracts),
        procurement_method_mix=procurement_method_mix(contracts),
        supplier_concentration=supplier_concentration(contracts),
    )


def write_gold(gold: Gold, gold_schema: str) -> None:
    """Replace every gold table. Gold is always rebuilt from silver."""
    for name in TABLES:
        (
            getattr(gold, name)
            .write.mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(f"{gold_schema}.{name}")
        )


def read_gold(spark: SparkSession, gold_schema: str) -> Gold:
    return Gold(**{name: spark.table(f"{gold_schema}.{name}") for name in TABLES})


# --- reconciliation ---------------------------------------------------------

# Gold tables whose rows add up to every silver contract: table -> value column.
_ADDS_UP_TO_SILVER = {
    "spend_by_department_year": "net_value",
    "spend_by_category_band": "total_value",
    "procurement_method_mix": "value",
}


def reconcile(contracts: DataFrame, gold: Gold) -> DataFrame:
    """Per department and gold table: silver's count and net value next to gold's.

    ``matches`` is false when they differ, including when a department is
    missing from one side. Every table that splits silver's rows into groups is
    checked: spend_by_department_year, spend_by_category_band and
    procurement_method_mix.
    """
    expected = contracts.groupBy("department").agg(
        F.count(F.lit(1)).alias("silver_contracts"),
        money_sum(_value()).alias("silver_net_value"),
    )
    checks = []
    for table, value in _ADDS_UP_TO_SILVER.items():
        actual = (
            getattr(gold, table)
            .groupBy("department")
            .agg(
                F.sum("contracts").alias("gold_contracts"),
                money_sum(F.col(value)).alias("gold_net_value"),
            )
        )
        checks.append(
            expected.join(actual, "department", "full").withColumn(
                "gold_table", F.lit(table)
            )
        )
    both = reduce(DataFrame.unionByName, checks)
    matches = F.coalesce(
        (F.col("silver_contracts") == F.col("gold_contracts"))
        & (F.col("silver_net_value") == F.col("gold_net_value")),
        F.lit(False),
    )
    return (
        both.select(
            "department",
            "gold_table",
            "silver_contracts",
            "gold_contracts",
            "silver_net_value",
            "gold_net_value",
        )
        .withColumn("matches", matches)
        .orderBy("department", "gold_table")
    )
