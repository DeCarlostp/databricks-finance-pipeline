import csv
import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType

from finpipe import gold, silver
from finpipe.bronze import load_file
from finpipe.schema import CONTRACTS

FIXTURE = Path(__file__).parent / "fixtures" / "gold" / "contracts.csv"
SILVER_FIXTURES = Path(__file__).parent / "fixtures" / "silver"
AS_OF = dt.date(2026, 12, 17)


def silver_rows(spark, rows):
    """Silver-shaped contracts from a few fields; the flags are set as silver does."""
    full = []
    for r in rows:
        value = Decimal(r["contract_value"])
        full.append(
            {
                "department": r["department"],
                "supplier_name": r["supplier_name"],
                "description": r.get("note"),
                "award_date": dt.date.fromisoformat(r["award_date"]),
                "contract_value": value,
                "procurement_method": r.get("procurement_method") or None,
                "contract_category": r.get("contract_category") or None,
                "is_variation_or_credit": value < 0,
                "is_variation": False,
                "is_value_not_stated": value == 0,
                "quality_warnings": [],
                "_source_file": "fixture",
            }
        )
    return spark.createDataFrame(
        [tuple(r.get(f) for f in CONTRACTS.fieldNames()) for r in full], CONTRACTS
    )


@pytest.fixture(scope="module")
def contracts(spark):
    with FIXTURE.open(newline="") as f:
        return silver_rows(spark, list(csv.DictReader(f))).cache()


@pytest.fixture(scope="module")
def built(contracts):
    return gold.build_gold(contracts)


def rows(df, *key):
    return {tuple(r[k] for k in key): r.asDict() for r in df.collect()}


def one_column(spark, column, values, schema="v string"):
    df = spark.createDataFrame([(v,) for v in values], schema)
    return [r[0] for r in df.select(column).collect()]


# --- financial year, size band, labels ---------------------------------------


@pytest.mark.parametrize(
    ("date", "expected"),
    [
        (dt.date(2024, 6, 30), "2023-24"),  # last day of the year
        (dt.date(2024, 7, 1), "2024-25"),  # first day of the next
        (dt.date(2025, 6, 30), "2024-25"),
        (dt.date(2024, 12, 31), "2024-25"),
        (dt.date(2025, 1, 1), "2024-25"),
        (dt.date(1999, 7, 1), "1999-00"),  # century rolls over
        (dt.date(2009, 7, 1), "2009-10"),
    ],
)
def test_financial_year_runs_1_july_to_30_june(spark, date, expected):
    assert one_column(spark, gold.financial_year("v"), [date], "v date") == [expected]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("-0.01", "Credit"),
        ("-50000.00", "Credit"),
        ("0.00", "Value not stated"),
        ("0.01", "Under $10k"),
        ("9999.99", "Under $10k"),
        ("10000.00", "$10k-100k"),
        ("99999.99", "$10k-100k"),
        ("100000.00", "$100k-1M"),
        ("999999.99", "$100k-1M"),
        ("1000000.00", "$1M-10M"),
        ("9999999.99", "$1M-10M"),
        ("10000000.00", "$10M+"),
    ],
)
def test_size_band_edges(spark, value, expected):
    df = silver_rows(
        spark,
        [
            {
                "department": "D",
                "supplier_name": "S",
                "award_date": "2024-07-01",
                "contract_value": value,
            }
        ],
    )
    band = df.select(gold.size_band().alias("b")).first()["b"]
    assert band == expected
    order = df.select(gold.size_band_order(gold.size_band())).first()[0]
    assert order == gold.SIZE_BANDS.index(expected) + 1


@pytest.mark.parametrize(
    ("published", "expected"),
    [
        (None, "Not published"),
        ("Open", "Open"),
        ("OPEN", "Open"),
        ("Limited", "Limited"),
        ("limited", "Limited"),
        ("Select", "Selective"),
        ("selective", "Selective"),
        ("N/A", "N/A"),  # kept as published
        ("Limited Market", "Limited Market"),  # not guessed
    ],
)
def test_procurement_method_label(spark, published, expected):
    got = one_column(spark, gold.procurement_method_label("v"), [published])
    assert got == [expected]


def test_supplier_key_ignores_case_and_spacing(spark):
    got = one_column(
        spark,
        gold.supplier_key("v"),
        ["Sample Fencing Pty Ltd", "sample  fencing pty ltd"],
    )
    assert got[0] == got[1]


# --- spend_by_department_year -----------------------------------------------


def test_spend_by_department_year(built):
    got = rows(built.spend_by_department_year, "department", "financial_year")
    assert set(got) == {
        ("Housing", "2023-24"),
        ("Housing", "2024-25"),
        ("Energy", "2014-15"),
        ("Energy", "2019-20"),
    }
    housing = got[("Housing", "2024-25")]
    assert housing["contracts"] == 6
    assert housing["gross_value"] == Decimal("10159999.99")
    assert housing["credits"] == Decimal("-2500.50")
    assert housing["net_value"] == Decimal("10157499.49")
    assert housing["value_not_stated"] == 1


def test_credits_reduce_net_value(built):
    energy = rows(built.spend_by_department_year, "department", "financial_year")[
        ("Energy", "2019-20")
    ]
    assert energy["gross_value"] == Decimal("50000.00")
    assert energy["credits"] == Decimal("-49410.28")
    assert energy["net_value"] == Decimal("589.72")
    assert energy["net_value"] == energy["gross_value"] + energy["credits"]


def test_a_year_without_credits_has_zero_credits_not_null(built):
    year = rows(built.spend_by_department_year, "department", "financial_year")[
        ("Housing", "2023-24")
    ]
    assert year["credits"] == Decimal("0.00")
    assert year["net_value"] == year["gross_value"] == Decimal("1000000.00")


def test_edge_dates_land_in_the_right_year(built):
    got = rows(built.spend_by_department_year, "department", "financial_year")
    # 30/06/2024 is the only 2023-24 contract; 01/07/2024 and 30/06/2025 are
    # both in 2024-25.
    assert got[("Housing", "2023-24")]["contracts"] == 1
    assert got[("Housing", "2024-25")]["contracts"] == 6


# --- spend_by_category_band -------------------------------------------------


def test_zero_value_contracts_are_counted_but_not_averaged(built):
    got = rows(
        built.spend_by_category_band, "department", "contract_category", "size_band"
    )
    not_stated = got[("Energy", "General Goods and Services", "Value not stated")]
    assert not_stated["contracts"] == 1
    assert not_stated["total_value"] == Decimal("0.00")
    assert not_stated["average_value"] is None
    band = got[("Energy", "General Goods and Services", "$10k-100k")]
    assert band["contracts"] == 3
    assert band["total_value"] == Decimal("111339.74")
    assert band["average_value"] == Decimal("37113.25")  # 111339.74 / 3


def test_zero_value_contracts_never_lower_an_average(spark):
    df = silver_rows(
        spark,
        [
            {
                "department": "D",
                "supplier_name": "S",
                "award_date": "2024-07-01",
                "contract_value": v,
            }
            for v in ("20000.00", "40000.00", "0.00", "0.00")
        ],
    )
    got = rows(gold.spend_by_category_band(df), "size_band")
    assert got[("$10k-100k",)]["average_value"] == Decimal("30000.00")
    assert got[("Value not stated",)]["contracts"] == 2
    assert got[("Value not stated",)]["average_value"] is None


def test_blank_category_is_not_stated_and_credits_have_their_own_band(built):
    got = rows(
        built.spend_by_category_band, "department", "contract_category", "size_band"
    )
    assert {k[1] for k in got if k[0] == "Housing"} == {"Not stated"}
    credit = got[("Housing", "Not stated", "Credit")]
    assert credit["total_value"] == credit["average_value"] == Decimal("-2500.50")
    assert (
        got[("Energy", "Information and Communication Technology", "Credit")][
            "contracts"
        ]
        == 1
    )
    housing_bands = {k[2] for k in got if k[0] == "Housing"}
    assert housing_bands == set(gold.SIZE_BANDS)


# --- procurement_method_mix -------------------------------------------------


def test_procurement_method_mix(built):
    got = rows(
        built.procurement_method_mix,
        "department",
        "financial_year",
        "procurement_method",
    )
    year = {k[2]: v for k, v in got.items() if k[:2] == ("Housing", "2024-25")}
    assert set(year) == {"Limited", "Selective", "Not published", "N/A"}
    limited = year["Limited"]
    assert limited["contracts"] == 2  # "Limited" and "limited"
    assert limited["value"] == Decimal("59999.99")
    assert limited["share_of_contracts"] == Decimal("0.3333")
    assert limited["share_of_value"] == Decimal("0.0059")  # of gross 10159999.99
    assert year["Selective"]["share_of_value"] == Decimal("0.9843")
    assert year["Not published"]["share_of_value"] == Decimal("0.0000")
    assert sum(r["contracts"] for r in year.values()) == 6


def test_value_shares_stay_between_0_and_1_when_credits_are_large(built):
    got = rows(
        built.procurement_method_mix,
        "department",
        "financial_year",
        "procurement_method",
    )
    # Net value for Energy 2019-20 is only $589.72, so a share of net would be
    # 5087% for Limited.
    open_ = got[("Energy", "2019-20", "Open")]
    limited = got[("Energy", "2019-20", "Limited")]
    assert open_["value"] == Decimal("-29410.28")
    assert open_["share_of_value"] == Decimal("0.4000")
    assert limited["share_of_value"] == Decimal("0.6000")
    assert open_["share_of_contracts"] == Decimal("0.7500")


def test_share_is_null_when_a_year_has_no_value(spark):
    df = silver_rows(
        spark,
        [
            {
                "department": "D",
                "supplier_name": "S",
                "award_date": "2024-07-01",
                "contract_value": "0.00",
            }
        ],
    )
    row = gold.procurement_method_mix(df).first()
    assert row["share_of_contracts"] == Decimal("1.0000")
    assert row["share_of_value"] is None
    assert gold.supplier_concentration(df).first()["top_10_share_of_value"] is None


# --- supplier_concentration -------------------------------------------------


def test_top_10_share_of_value(spark):
    suppliers = [
        {
            "department": "Police",
            "supplier_name": f"Supplier {n:02d}",
            "award_date": "2023-07-03",
            "contract_value": f"{n * 1000}.00",
        }
        for n in range(1, 13)
    ]
    extra = [
        # a credit and a $0 contract don't change the gross shares
        {**suppliers[0], "contract_value": "-500.00"},
        {**suppliers[0], "supplier_name": "Supplier 13", "contract_value": "0.00"},
    ]
    row = gold.supplier_concentration(silver_rows(spark, suppliers + extra)).first()
    assert row["distinct_suppliers"] == 13
    # top 10 are suppliers 3 to 12: 75,000 of 78,000
    assert row["top_10_share_of_value"] == Decimal("0.9615")


def test_fewer_than_10_suppliers_is_a_share_of_1(built):
    got = rows(built.supplier_concentration, "department", "financial_year")
    housing = got[("Housing", "2024-25")]
    # "Sample Fencing Pty Ltd" and "sample  fencing pty ltd" are one supplier
    assert housing["distinct_suppliers"] == 5
    assert housing["top_10_share_of_value"] == Decimal("1.0000")


# --- schema and privacy -----------------------------------------------------

LABELS = {
    "department",
    "financial_year",
    "contract_category",
    "size_band",
    "procurement_method",
}
MONEY_COLUMNS = {
    "gross_value",
    "credits",
    "net_value",
    "total_value",
    "average_value",
    "value",
}


@pytest.mark.parametrize("table", gold.TABLES)
def test_money_and_share_types(built, table):
    for field in getattr(built, table).schema.fields:
        if field.name in MONEY_COLUMNS:
            assert field.dataType == DecimalType(18, 2), field.name
        if field.name.startswith("share_") or "_share_" in field.name:
            assert field.dataType == DecimalType(5, 4), field.name


@pytest.mark.parametrize("table", gold.TABLES)
def test_no_supplier_names_in_gold(contracts, built, table):
    df = getattr(built, table)
    text = {f.name for f in df.schema.fields if isinstance(f.dataType, StringType)}
    assert text <= LABELS
    names = {r[0].upper() for r in contracts.select("supplier_name").collect()}
    for r in df.collect():
        for column in text:
            assert (r[column] or "").upper() not in names


# --- reconciliation ---------------------------------------------------------


def test_gold_reconciles_to_silver(contracts, built):
    result = gold.reconcile(contracts, built)
    assert result.count() == 2 * 3  # 2 departments x 3 tables
    assert result.where(~F.col("matches")).count() == 0


def test_reconcile_finds_a_missing_row(contracts, built):
    broken = gold.Gold(
        **{
            **{t: getattr(built, t) for t in gold.TABLES},
            "spend_by_department_year": built.spend_by_department_year.where(
                F.col("financial_year") != "2019-20"
            ),
        }
    )
    bad = gold.reconcile(contracts, broken).where(~F.col("matches")).collect()
    assert [(r["department"], r["gold_table"]) for r in bad] == [
        ("Energy", "spend_by_department_year")
    ]


def test_reconcile_finds_a_department_missing_from_gold(contracts, built):
    broken = gold.Gold(
        **{
            t: getattr(built, t).where(F.col("department") != "Energy")
            for t in gold.TABLES
        }
    )
    bad = gold.reconcile(contracts, broken).where(~F.col("matches"))
    assert bad.count() == 3


def test_gold_from_the_silver_fixtures_reconciles(spark, bronze_schema, gold_schema):
    for name in ("housing.csv", "environment.csv", "police.csv", "energy.csv"):
        load_file(spark, SILVER_FIXTURES / name, bronze_schema)
    contracts = silver.build_silver(spark, bronze_schema, as_of=AS_OF).contracts
    gold.write_gold(gold.build_gold(contracts), gold_schema)
    result = gold.reconcile(contracts, gold.read_gold(spark, gold_schema))
    assert result.count() == 4 * 3
    assert result.where(~F.col("matches")).count() == 0


def test_rebuilding_replaces_gold(spark, contracts, built, gold_schema):
    gold.write_gold(built, gold_schema)
    gold.write_gold(built, gold_schema)
    written = gold.read_gold(spark, gold_schema)
    assert (
        written.spend_by_department_year.count()
        == built.spend_by_department_year.count()
    )
