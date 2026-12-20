import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from finpipe import rules

TODAY = dt.date(2026, 12, 17)


def reasons(spark, check, rows, schema):
    """Run one rule over a few rows and return its reason for each."""
    df = spark.createDataFrame(rows, schema)
    return [r[0] for r in df.select(check).collect()]


def test_missing_supplier_name(spark):
    got = reasons(
        spark,
        rules.missing_supplier_name(),
        [("Example Pty Ltd",), (None,)],
        "supplier_name string",
    )
    assert got[0] is None
    assert "supplier name is blank" in got[1]


@pytest.mark.parametrize(
    ("abn", "ok"),
    [
        ("51824753556", True),  # the ATO's own example
        ("53004085616", True),
        ("51824753557", False),  # last digit changed
        ("12345678901", False),
        ("5182475355", False),  # 10 digits
        ("5182475355a", False),
    ],
)
def test_abn_checksum(spark, abn, ok):
    df = spark.createDataFrame([(abn,)], "abn string")
    assert df.select(rules.abn_checksum_ok(F.col("abn"))).first()[0] is ok


def test_abn_checksum_matches_a_plain_python_version(spark):
    weights = (10, 1, 3, 5, 7, 9, 11, 13, 15, 17, 19)

    def python_ok(abn):
        digits = [int(c) for c in abn]
        digits[0] -= 1
        return sum(d * w for d, w in zip(digits, weights, strict=True)) % 89 == 0

    abns = [f"{n:011d}" for n in range(51824753500, 51824753700)]
    df = spark.createDataFrame([(a,) for a in abns], "abn string")
    got = [r[0] for r in df.select(rules.abn_checksum_ok(F.col("abn"))).collect()]
    assert got == [python_ok(a) for a in abns]
    assert any(got)


def test_invalid_abn(spark):
    got = reasons(
        spark,
        rules.invalid_abn(),
        [
            ("51,824,753,556", "51824753556"),
            ("12,345,678,901", "12345678901"),
            ("1234", "1234"),
            (None, None),
        ],
        "raw_supplier_abn string, supplier_abn string",
    )
    assert got[0] is None
    assert "checksum" in got[1]
    assert "not 11 digits" in got[2]
    assert got[3] is None  # blank is missing_abn's job, not an error


def test_missing_abn_only_where_the_layout_has_an_abn_column(spark):
    got = reasons(
        spark,
        rules.missing_abn(),
        [("51824753556", True), (None, True), (None, False)],
        "raw_supplier_abn string, _abn_published boolean",
    )
    assert got[0] is None
    assert "ABN is blank" in got[1]
    assert got[2] is None  # no ABN column at all: recorded in DECISIONS.md


VALUES = "raw_contract_value string, contract_value decimal(18,2)"


def test_value_not_parsed(spark):
    got = reasons(
        spark,
        rules.value_not_parsed(),
        [("$12,345.00", Decimal("12345.00")), ("TBC", None), (None, None)],
        VALUES,
    )
    assert got[0] is None
    assert "'TBC' can't be read" in got[1]
    assert "blank" in got[2]


def test_value_not_stated(spark):
    got = reasons(
        spark,
        rules.value_not_stated(),
        [
            ("$1", Decimal("1")),
            ("$0", Decimal("0")),
            ("-$5", Decimal("-5")),
            ("x", None),
        ],
        VALUES,
    )
    assert got[1] == (
        "The contract value is $0, which usually means a standing offer "
        "arrangement whose spending happens later through separate orders."
    )
    assert [got[0], got[2], got[3]] == [None, None, None]  # negative is not warned


def test_value_not_stated_is_a_warning():
    severity = {r.name: r.severity for r in rules.row_rules(F.current_date())}
    assert severity["value_not_stated"] == rules.WARNING
    assert "value_is_zero" not in severity


def test_is_value_not_stated(spark):
    df = spark.createDataFrame(
        [(Decimal("0"),), (Decimal("1"),), (Decimal("-1"),), (None,)],
        "contract_value decimal(18,2)",
    )
    got = [r[0] for r in df.select(rules.is_value_not_stated()).collect()]
    assert got == [True, False, False, False]


def test_is_variation_or_credit(spark):
    df = spark.createDataFrame(
        [(Decimal("-49410.28"),), (Decimal("1"),), (None,)],
        "contract_value decimal(18,2)",
    )
    got = [r[0] for r in df.select(rules.is_variation_or_credit()).collect()]
    assert got == [True, False, False]


def test_value_below_threshold(spark):
    got = reasons(
        spark,
        rules.value_below_threshold(),
        [
            ("$9,999.99", Decimal("9999.99")),
            ("$10,000", Decimal("10000")),
            ("$0", Decimal("0")),  # value_not_stated covers this
        ],
        VALUES,
    )
    assert "under the $10,000" in got[0]
    assert got[1:] == [None, None]


DATES = "raw_award_date string, award_date date"


def test_date_not_parsed(spark):
    got = reasons(
        spark,
        rules.date_not_parsed(),
        [("9/02/2018", dt.date(2018, 2, 9)), ("31/02/2024", None), (None, None)],
        DATES,
    )
    assert got[0] is None
    assert "'31/02/2024' isn't a real date" in got[1]
    assert "blank" in got[2]


def test_date_in_future(spark):
    got = reasons(
        spark,
        rules.date_in_future(F.lit(TODAY)),
        [
            ("17/12/2026", dt.date(2026, 12, 17)),
            ("18/12/2026", dt.date(2026, 12, 18)),
            ("x", None),
        ],
        DATES,
    )
    assert got[0] is None and got[2] is None
    assert (
        got[1]
        == "The award date 18/12/2026 is after 17/12/2026, the day this check ran."
    )


DUPLICATES = (
    "department string, agency string, contract_id string, supplier_name string, "
    "supplier_abn string, description string, award_date date, "
    "contract_value decimal(18,2), procurement_method string, "
    "limited_tender_reason string, contract_category string, "
    "_loaded_at timestamp, _source_file string, _bronze_row string"
)
LOADED = dt.datetime(2026, 12, 17, 9, 0)
DAY, VALUE = dt.date(2024, 7, 1), Decimal("20000")


def contract(tag, contract_id="DEC-1", day=DAY, value=VALUE, **changes):
    row = {
        "department": "Energy",
        "agency": "Test Energy",
        "contract_id": contract_id,
        "supplier_name": "Roof Co",
        "supplier_abn": "51824753556",
        "description": "Roof",
        "award_date": day,
        "contract_value": value,
        "procurement_method": "Open",
        "limited_tender_reason": None,
        "contract_category": "Works",
        "_loaded_at": LOADED,
        "_source_file": "/v/b.csv",
        "_bronze_row": tag,
        **changes,
    }
    return tuple(row.values())


def by_tag(spark, rows, column, name):
    df = spark.createDataFrame(rows, DUPLICATES)
    return {
        r["_bronze_row"]: r[name]
        for r in df.select("_bronze_row", column.alias(name)).collect()
    }


def test_duplicate_needs_every_business_field_to_match(spark):
    rows = [
        contract("1"),
        # Identical, loaded earlier from another file: this one is kept.
        contract("2", _loaded_at=LOADED.replace(hour=8), _source_file="/v/a.csv"),
        # Same ID, one field different: not a duplicate.
        contract("3", description="Roof, stage 2"),
        contract("4", supplier_name="ROOF CO"),  # case counts
        # Same everything in another department: a different contract.
        contract("5", department="Police"),
        # No contract ID, every other field the same: still a duplicate.
        contract("6", contract_id=None),
        contract("7", contract_id=None),
    ]
    got = by_tag(spark, rows, rules.duplicate_contract(), "reason")
    assert got["2"] is None
    assert got["1"] == (
        "Every field matches another Energy contract with contract ID DEC-1. "
        "The first copy (from a.csv) is kept in silver."
    )
    assert [got[t] for t in "345"] == [None, None, None]
    assert (got["6"] is None) != (got["7"] is None)
    assert "Every field matches another Energy contract. The first" in (
        got["6"] or got["7"]
    )


def test_same_id_with_a_different_value_or_date_is_kept_and_flagged(spark):
    rows = [
        contract("1"),
        contract("2", value=Decimal("25000")),  # value changed
        contract("3", contract_id="DEC-2"),
        contract("4", contract_id="DEC-2", day=dt.date(2024, 8, 1)),  # date changed
        # Same ID, value and date, other words: not a variation.
        contract("5", contract_id="DEC-3"),
        contract("6", contract_id="DEC-3", description="Roof works"),
        contract("7", contract_id=None),
        contract("8", contract_id=None, value=Decimal("1")),
    ]
    assert by_tag(spark, rows, rules.duplicate_contract(), "reason") == {
        t: None for t in "12345678"
    }
    flags = by_tag(spark, rows, rules.is_variation(), "flag")
    assert flags == {
        "1": True,
        "2": True,
        "3": True,
        "4": True,
        "5": False,
        "6": False,
        "7": False,  # no ID, nothing to link
        "8": False,
    }


def test_find_issues_lists_each_broken_rule(spark):
    df = spark.createDataFrame([(None, "TBC")], "supplier_name string, v string")
    found = rules.find_issues(
        [
            rules.Rule(
                "missing_supplier_name", rules.ERROR, rules.missing_supplier_name()
            ),
            rules.Rule("always", rules.WARNING, F.lit("why")),
            rules.Rule("never", rules.ERROR, F.lit(None).cast("string")),
        ]
    )
    issues = df.select(found).first()[0]
    assert [(i["rule"], i["severity"]) for i in issues] == [
        ("missing_supplier_name", "error"),
        ("always", "warning"),
    ]
