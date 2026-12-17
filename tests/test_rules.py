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


def test_missing_abn_is_only_for_blanks(spark):
    got = reasons(
        spark,
        rules.missing_abn(),
        [("51824753556",), (None,)],
        "raw_supplier_abn string",
    )
    assert got[0] is None
    assert "No supplier ABN" in got[1]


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


def test_value_not_positive(spark):
    got = reasons(
        spark,
        rules.value_not_positive(),
        [
            ("$1", Decimal("1")),
            ("$0", Decimal("0")),
            ("-$5", Decimal("-5")),
            ("x", None),
        ],
        VALUES,
    )
    assert got[0] is None and got[3] is None
    assert all("zero or negative" in g for g in got[1:3])


def test_value_below_threshold(spark):
    got = reasons(
        spark,
        rules.value_below_threshold(),
        [
            ("$9,999.99", Decimal("9999.99")),
            ("$10,000", Decimal("10000")),
            ("$0", Decimal("0")),  # value_not_positive covers this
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
    "department string, contract_id string, supplier_name string, "
    "description string, award_date date, contract_value decimal(18,2), "
    "_loaded_at timestamp, _source_file string, _bronze_row string"
)


def test_duplicate_contract(spark):
    loaded = dt.datetime(2026, 12, 17, 9, 0)
    day, value = dt.date(2024, 7, 1), Decimal("20000")
    rows = [
        # Same ID twice in Energy: the earlier load is kept.
        ("Energy", "DEC-1", "A", "x", day, value, loaded, "/v/b.csv", "1"),
        (
            "Energy",
            "DEC-1",
            "B",
            "y",
            day,
            value,
            loaded.replace(hour=8),
            "/v/a.csv",
            "2",
        ),
        # Same ID in another department is a different contract.
        ("Police", "DEC-1", "A", "x", day, value, loaded, "/v/c.csv", "3"),
        # No ID: matched on supplier (any case), description, date and value.
        ("Housing", None, "Roof Co", "Roof", day, value, loaded, "/v/h.csv", "4"),
        ("Housing", None, "ROOF CO", "roof", day, value, loaded, "/v/h.csv", "5"),
        (
            "Housing",
            None,
            "Roof Co",
            "Roof",
            day,
            Decimal("1"),
            loaded,
            "/v/h.csv",
            "6",
        ),
    ]
    df = spark.createDataFrame(rows, DUPLICATES)
    got = {
        r["_bronze_row"]: r["reason"]
        for r in df.select(
            "_bronze_row", rules.duplicate_contract().alias("reason")
        ).collect()
    }
    assert got["2"] is None and got["1"].startswith("Contract ID DEC-1 appears more")
    assert "(from a.csv)" in got["1"]
    assert got["3"] is None
    assert got["4"] is None and got["5"].startswith("Same supplier, description")
    assert got["6"] is None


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
