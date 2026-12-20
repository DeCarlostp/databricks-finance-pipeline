import csv
import datetime as dt
from collections import Counter
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from finpipe import silver
from finpipe.bronze import LAYOUTS, load_file, read_bronze
from finpipe.schema import COLUMN_MAPPINGS, CONTRACTS, DEPARTMENTS, QUARANTINE

FIXTURES = Path(__file__).parent / "fixtures" / "silver"
TABLES = {
    "housing.csv": "contracts_housing",
    "environment.csv": "contracts_environment",
    "police.csv": "contracts_police",
    "energy.csv": "contracts_energy",
}
AS_OF = dt.date(2026, 12, 17)


def one_column(spark, column, values):
    df = spark.createDataFrame([(v,) for v in values], "v string")
    return [r[0] for r in df.select(column).collect()]


# --- mappings ---------------------------------------------------------------


def test_every_bronze_layout_has_a_mapping_and_a_department():
    assert set(COLUMN_MAPPINGS) == set(LAYOUTS) == set(DEPARTMENTS)


@pytest.mark.parametrize("table", sorted(LAYOUTS))
def test_mappings_only_use_columns_the_layout_has(table):
    used = {c for c in COLUMN_MAPPINGS[table].values() if c}
    assert used <= set(LAYOUTS[table])


@pytest.mark.parametrize("table", sorted(LAYOUTS))
def test_mappings_fill_every_silver_column(table):
    assert set(COLUMN_MAPPINGS[table]) == set(silver.MAPPED_COLUMNS)


# --- text, dates, money -----------------------------------------------------


def test_clean_text_trims_non_breaking_spaces_and_blanks(spark):
    got = one_column(
        spark, silver.clean_text("v"), ["QPS\u00a0\u00a0", "  a b  ", "   ", "", None]
    )
    assert got == ["QPS", "a b", None, None, None]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("9/02/2018", dt.date(2018, 2, 9)),  # Housing
        ("31/7/2024", dt.date(2024, 7, 31)),  # Environment, no leading zero
        ("10/07/2023", dt.date(2023, 7, 10)),  # Police
        ("8/09/2020", dt.date(2020, 9, 8)),  # Energy
        (" 1/1/2024 ", dt.date(2024, 1, 1)),
        ("31/07/2024 0:00", dt.date(2024, 7, 31)),
        ("31/07/2024 12:00:00 AM", dt.date(2024, 7, 31)),
        ("2024-07-31", dt.date(2024, 7, 31)),
        ("2024-07-31T00:00:00", dt.date(2024, 7, 31)),
        ("31-Jul-2024", dt.date(2024, 7, 31)),
        ("31-JUL-2024", dt.date(2024, 7, 31)),
        ("31 Jul 2024", dt.date(2024, 7, 31)),
        ("31 July 2024", dt.date(2024, 7, 31)),
        ("31-7-2024", dt.date(2024, 7, 31)),
        ("31.07.2024", dt.date(2024, 7, 31)),
        ("31/02/2024", None),  # no such day
        ("12/07/23", None),  # two-digit year: not guessed
        ("07/31/2024", None),  # month first
        ("45504", None),  # Excel serial number
        ("TBC", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_date(spark, text, expected):
    assert one_column(spark, silver.parse_date("v"), [text]) == [expected]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("$3,640,884", "3640884.00"),  # Housing
        ("$432,571", "432571.00"),  # Environment
        (" $1,666,152.52 ", "1666152.52"),  # Environment, padded
        (" $18,480.00 ", "18480.00"),  # Police
        (" $61,339.74 ", "61339.74"),  # Energy
        ("-$49,410.28 ", "-49410.28"),  # Energy, negative
        ("$-49,410.28", "-49410.28"),
        ("(1,500.00)", "-1500.00"),
        ("12345", "12345.00"),
        ("12345.5", "12345.50"),
        ("$ 25,000.50", "25000.50"),
        ("AUD 11,000", "11000.00"),
        ("$0", "0.00"),
        ("$\u00a012,000", "12000.00"),
        ("$1,23,4", None),  # commas in the wrong places
        ("$50,000.123", None),  # more than cents: not rounded
        ("--5", None),
        ("(-5)", None),
        ("$1.2M", None),
        ("TBC", None),
        ("-", None),
        ("", None),
        (None, None),
        ("1" * 17, None),  # too big for DECIMAL(18,2)
    ],
)
def test_parse_money(spark, text, expected):
    got = one_column(spark, silver.parse_money("v"), [text])
    assert got == [Decimal(expected) if expected else None]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("68,143,449,067", "68143449067"),
        ("51 824 753 556", "51824753556"),
        ("51-824-753-556", "51824753556"),
        (" 51824753556 ", "51824753556"),
        ("5.18248E+10", "5.18248E+10"),  # left alone, so the rule rejects it
        (None, None),
    ],
)
def test_clean_abn(spark, text, expected):
    assert one_column(spark, silver.clean_abn("v"), [text]) == [expected]


# --- whole layouts, from fixture to silver and quarantine -------------------

# Description -> where each fixture row should end up. For silver rows, the
# warnings; for quarantine rows, the rule that sent them there.
# Only Energy's file has some ABNs filled, so only its blank ABNs get a warning.
# Housing has no ABN column, and the Environment and Police files leave theirs
# blank on every row: those sources publish no ABNs, so no per-row warning.
A = ["missing_abn"]
EXPECTED = {
    "H01 roof repairs": [("silver", []), ("quarantine", "duplicate_contract")],
    "H02 fencing": [("silver", [])],
    "H03 small job": [("silver", ["value_below_threshold"])],
    "H05 no supplier": [("quarantine", "missing_supplier_name")],
    "H06 bad day": [("quarantine", "date_not_parsed")],
    "H07 iso date": [("silver", [])],
    "H08 future": [("quarantine", "date_in_future")],
    "H09 with time": [("silver", [])],
    "H10 limited": [("silver", [])],
    "E01 survey": [("silver", [])],
    "E02 reef study": [("silver", [])],
    "E03 credit note": [("silver", [])],
    "E04 nothing": [("silver", ["value_not_stated"])],
    "E05 tbc": [("quarantine", "value_not_parsed")],
    "E06 text month": [("silver", [])],
    "E07 bracketed": [("silver", [])],
    "E08 two problems": [("quarantine", "missing_supplier_name")],
    "E09 blank value": [("quarantine", "value_not_parsed")],
    "E10 padded": [("silver", [])],
    "P01 RADIO PARTS": [("silver", [])],
    "P02 REVIEW": [("silver", [])],
    "P03 BAD COMMAS": [("quarantine", "value_not_parsed")],
    "P04 NO DATE": [("quarantine", "date_not_parsed")],
    "P05 TWO YEAR DIGITS": [("quarantine", "date_not_parsed")],
    "P06 TOO MANY CENTS": [("quarantine", "value_not_parsed")],
    "G01 labour hire – stage 1": [("silver", [])],
    "G02 refund": [("silver", [])],
    "G03 bad checksum": [("quarantine", "invalid_abn")],
    "G04 short abn": [("quarantine", "invalid_abn")],
    "G05 no abn": [("silver", A), ("quarantine", "duplicate_contract")],
    "G06 same id again": [("silver", [])],
    "G07 science abn": [("quarantine", "invalid_abn")],
    "G09 same id and value, new words": [("silver", A)],
}


@pytest.fixture
def loaded(spark, bronze_schema):
    for name in TABLES:
        load_file(spark, FIXTURES / name, bronze_schema)
    return bronze_schema


@pytest.fixture
def built(spark, loaded):
    return silver.build_silver(spark, loaded, as_of=AS_OF)


def outcomes(built):
    got = {}
    for r in built.contracts.collect():
        warnings = [w["rule"] for w in r["quality_warnings"]]
        got.setdefault(r["description"], []).append(("silver", warnings))
    for r in built.quarantine.collect():
        got.setdefault(r["description"], []).append(("quarantine", r["rule"]))
    return {k: sorted(v, key=str) for k, v in got.items()}


def test_each_fixture_row_lands_where_expected(built):
    assert outcomes(built) == {k: sorted(v, key=str) for k, v in EXPECTED.items()}


@pytest.mark.parametrize("name", sorted(TABLES))
def test_each_layout_is_conformed(spark, name):
    table = TABLES[name]
    df = silver.conform(read_bronze(spark, FIXTURES / name), table)
    rows = df.collect()
    assert {r["department"] for r in rows} == {DEPARTMENTS[table]}
    assert {r["_bronze_table"] for r in rows} == {table}
    # Every row has a description, and every description is a key in EXPECTED.
    assert {r["description"] for r in rows} <= set(EXPECTED)


def test_bronze_rows_equal_silver_plus_quarantine(spark, loaded, built):
    bronze = silver.read_bronze_tables(spark, loaded)
    total = sum(len(v) for v in EXPECTED.values())
    assert bronze.count() == total
    assert built.contracts.count() + built.quarantine.count() == total


def test_every_bronze_row_is_counted_once(spark, loaded, built):
    """Each bronze row's fingerprint comes out as often as it went in."""
    bronze = silver.read_bronze_tables(spark, loaded)
    fingerprints = Counter(r[0] for r in bronze.select("_row_hash").collect())
    out = Counter(r[0] for r in built.contracts.select("_row_hash").collect())
    out.update(r[0] for r in built.quarantine.select("_row_hash").collect())
    assert out == fingerprints
    # H01 is in the Housing file twice, word for word: one of each goes out.
    assert max(fingerprints.values()) == 2


def test_output_columns_match_the_schema(built):
    def types(schema):
        return [(f.name, f.dataType.simpleString()) for f in schema.fields]

    assert types(built.contracts.schema) == types(CONTRACTS)
    assert types(built.quarantine.schema) == types(QUARANTINE)


def test_silver_values_are_parsed_and_trimmed(built):
    rows = {r["description"]: r for r in built.contracts.collect()}
    assert rows["P01 RADIO PARTS"]["agency"] == "QPS"
    assert rows["P02 REVIEW"]["agency"] == "IGEM"
    assert rows["H02 fencing"]["supplier_name"] == "Sample Fencing Pty Ltd"
    assert rows["H09 with time"]["award_date"] == dt.date(2024, 3, 15)
    assert rows["H09 with time"]["contract_value"] == Decimal("25000.50")
    assert rows["H10 limited"]["limited_tender_reason"] == "Sole supplier"
    assert rows["E10 padded"]["limited_tender_reason"] == "Urgency"
    assert rows["E01 survey"]["contract_category"] == "Consulting"
    energy = rows["G01 labour hire – stage 1"]
    assert energy["contract_id"] == "DEC-001"
    assert energy["supplier_abn"] == "51824753556"
    assert energy["contract_value"] == Decimal("61339.74")
    assert energy["award_date"] == dt.date(2020, 9, 8)
    assert rows["H01 roof repairs"]["contract_id"] is None


def test_negative_values_stay_in_silver_flagged(built):
    rows = {r["description"]: r for r in built.contracts.collect()}
    credits = {d for d, r in rows.items() if r["is_variation_or_credit"]}
    assert credits == {"E03 credit note", "E07 bracketed", "G02 refund"}
    assert rows["G02 refund"]["contract_value"] == Decimal("-49410.28")
    assert rows["E07 bracketed"]["contract_value"] == Decimal("-1500.00")


def test_contract_ids_with_two_versions_are_flagged_as_variations(built):
    rows = {r["description"]: r for r in built.contracts.collect()}
    variations = {d for d, r in rows.items() if r["is_variation"]}
    # DEC-001 has two values and dates. DEC-005 has one, under two descriptions.
    assert variations == {"G01 labour hire – stage 1", "G06 same id again"}


def test_zero_values_stay_in_silver_flagged(built):
    rows = {r["description"]: r for r in built.contracts.collect()}
    not_stated = {d for d, r in rows.items() if r["is_value_not_stated"]}
    assert not_stated == {"E04 nothing"}
    assert rows["E04 nothing"]["contract_value"] == Decimal("0.00")


def test_quarantine_keeps_the_reason_and_the_published_row(built):
    rows = {r["description"]: r for r in built.quarantine.collect()}
    two = rows["E08 two problems"]
    assert (two["rule"], two["severity"]) == ("missing_supplier_name", "error")
    assert [i["rule"] for i in two["quality_issues"]] == [
        "missing_supplier_name",
        "value_not_parsed",
    ]
    assert two["raw_contract_value"] == "TBC"
    assert '"contract_value":"TBC"' in two["_bronze_row"]
    assert '"supplier_name":null' in two["_bronze_row"]
    assert two["_bronze_table"] == "contracts_environment"

    duplicate = rows["G05 no abn"]
    assert duplicate["reason"] == (
        "Every field matches another Energy contract with contract ID DEC-005. "
        "The first copy (from energy.csv) is kept in silver."
    )
    assert rows["H08 future"]["reason"] == (
        "The award date 01/01/2099 is after 17/12/2026, the day this check ran."
    )


def test_bronze_tables_that_do_not_exist_yet_are_skipped(spark, bronze_schema):
    load_file(spark, FIXTURES / "police.csv", bronze_schema)
    result = silver.build_silver(spark, bronze_schema, as_of=AS_OF)
    assert result.contracts.count() + result.quarantine.count() == 6


def test_no_bronze_tables_is_an_error(spark, bronze_schema):
    with pytest.raises(ValueError, match="No bronze contract tables"):
        silver.build_silver(spark, bronze_schema)


def test_rebuilding_replaces_silver(spark, loaded, built, silver_schema):
    silver.write_silver(built, silver_schema)
    silver.write_silver(silver.build_silver(spark, loaded, as_of=AS_OF), silver_schema)
    counts = {
        r["department"]: (r["bronze"], r["silver"], r["quarantine"])
        for r in silver.counts_by_department(spark, loaded, silver_schema).collect()
    }
    assert counts == {
        "Energy": (9, 5, 4),
        "Environment": (10, 7, 3),
        "Housing": (10, 6, 4),
        "Police": (6, 2, 4),
    }


@pytest.mark.parametrize("zone", ["UTC", "Australia/Brisbane", "America/Los_Angeles"])
def test_brisbane_today_ignores_the_session_time_zone(spark, zone):
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", zone)
    try:
        got = spark.range(1).select(silver.brisbane_today()).first()[0]
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    brisbane = dt.timezone(dt.timedelta(hours=10))  # no daylight saving in QLD
    assert got == dt.datetime.now(brisbane).date()


def test_abn_published_by_source(spark):
    rows = [
        # A file with some ABNs filled publishes ABNs.
        ("contracts_energy", "/v/a.csv", "51824753556", True),
        ("contracts_energy", "/v/a.csv", None, True),
        # Same layout, a file blank on every row: not published.
        ("contracts_energy", "/v/b.csv", None, True),
        ("contracts_energy", "/v/b.csv", None, True),
        # No ABN column at all.
        ("contracts_housing", "/v/h.csv", None, False),
    ]
    df = spark.createDataFrame(
        rows,
        "_bronze_table string, _source_file string, raw_supplier_abn string, "
        "_abn_published boolean",
    )
    got = [
        (r["_source_file"], r["p"])
        for r in df.select(
            "_source_file", silver.abn_published_by_source().alias("p")
        ).collect()
    ]
    assert sorted(got) == [
        ("/v/a.csv", True),
        ("/v/a.csv", True),
        ("/v/b.csv", False),
        ("/v/b.csv", False),
        ("/v/h.csv", False),
    ]


def test_blank_abn_warns_only_in_a_file_that_has_some_abns(
    spark, bronze_schema, tmp_path
):
    """Two Environment files: one all blank, one with a single ABN filled."""
    original = FIXTURES / "environment.csv"
    text = original.read_text(encoding="utf-8-sig").splitlines(keepends=True)
    records = list(csv.reader(text))
    abn = records[0].index("Supplier ABN")
    description = records[0].index("Contract description/name")
    for record in records[1:]:
        record[description] += " 2025"  # so they aren't duplicates of the first file
    records[1][abn] = "51 824 753 556"  # E01 survey
    later = tmp_path / "environment 2025.csv"
    with later.open("w", encoding="utf-8", newline="") as out:
        csv.writer(out, lineterminator="\r\n").writerows(records)

    load_file(spark, original, bronze_schema)
    load_file(spark, later, bronze_schema)
    built = silver.build_silver(spark, bronze_schema, as_of=AS_OF)

    warned = built.contracts.select(
        F.element_at(F.split("_source_file", "/"), -1).alias("file"),
        F.exists("quality_warnings", lambda w: w["rule"] == "missing_abn").alias("w"),
    ).collect()
    by_file = {}
    for r in warned:
        by_file.setdefault(r["file"], []).append(r["w"])
    assert set(by_file["environment.csv"]) == {False}
    # E01 now has an ABN; every other silver row in that file is blank.
    later_rows = by_file["environment%202025.csv"]
    assert later_rows.count(False) == 1 and later_rows.count(True) == 6
