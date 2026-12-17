import shutil
from pathlib import Path

import pytest
from pyspark.sql.types import StringType, TimestampType

from finpipe.bronze import (
    LAYOUTS,
    UnknownLayoutError,
    clean_names,
    detect_layout,
    inspect_csv,
    load_file,
    read_bronze,
)

FIXTURES = Path(__file__).parent / "fixtures"
HOUSING = FIXTURES / "housing.csv"
POLICE = FIXTURES / "police.csv"
METADATA = {"_source_file", "_loaded_at"}


def test_clean_names_handles_brackets_spaces_and_blanks():
    header = ["Agency (Dept or Stat Body)", " Contract value ", ""]
    assert clean_names(header) == (
        "agency_dept_or_stat_body",
        "contract_value",
        "unnamed_3",
    )


@pytest.mark.parametrize(
    ("path", "table"),
    [(HOUSING, "contracts_housing"), (POLICE, "contracts_police")],
)
def test_each_layout_is_recognised(path, table):
    assert detect_layout(path, inspect_csv(path).columns) == table


def test_unknown_layout_is_rejected(tmp_path):
    path = tmp_path / "new.csv"
    path.write_text("Award contract date,Surprise\n1/07/2024,x\n")
    with pytest.raises(UnknownLayoutError, match="surprise"):
        detect_layout(path, inspect_csv(path).columns)


def test_file_without_a_header_is_rejected(tmp_path):
    path = tmp_path / "notes.csv"
    path.write_text("hello,world\n")
    with pytest.raises(UnknownLayoutError, match="no header row"):
        inspect_csv(path)


@pytest.mark.parametrize("path", [HOUSING, POLICE])
def test_all_source_columns_are_strings(spark, path):
    fields = read_bronze(spark, path).schema.fields
    source = [f for f in fields if f.name not in METADATA]
    assert tuple(f.name for f in source) == inspect_csv(path).columns
    assert all(f.dataType == StringType() for f in source)


@pytest.mark.parametrize("path", [HOUSING, POLICE])
def test_metadata_columns_are_added(spark, path):
    df = read_bronze(spark, path)
    assert df.schema["_loaded_at"].dataType == TimestampType()
    for row in df.collect():
        assert row["_source_file"].endswith(path.name)
        assert row["_loaded_at"] is not None


def test_values_are_kept_exactly_as_published(spark):
    rows = read_bronze(spark, HOUSING).collect()
    assert [r["contract_value"] for r in rows] == ["$3,640,884", "$12,500", "$10,001"]
    assert rows[0]["award_contract_date"] == "9/02/2024"
    assert rows[1]["contract_description_name"] == 'Painting\nStage 2, "north" block'
    assert rows[2]["supplier_name"] == "0042 Fencing Pty Ltd"


def test_legend_above_the_header_is_not_loaded(spark):
    rows = read_bronze(spark, POLICE).collect()
    assert inspect_csv(POLICE).header_index == 4
    assert [r["contract_value"] for r in rows] == [" $29,700.00 ", " $1,062,510.98 "]
    assert rows[0]["agency_dept_or_stat_body"] == "TPS  "


def test_windows_1252_files_are_decoded(spark, tmp_path):
    path = tmp_path / "energy.csv"
    columns = LAYOUTS["contracts_energy"]
    values = ["Labour hire – stage 2" if "description" in c else "x" for c in columns]
    text = ",".join(columns) + "\r\n" + ",".join(values) + "\r\n"
    path.write_bytes(text.encode("cp1252"))
    row = read_bronze(spark, path).first()
    assert row["contract_description_name"] == "Labour hire – stage 2"


def test_row_with_too_many_fields_stops_the_load(spark, bronze_schema, tmp_path):
    path = tmp_path / "broken.csv"
    path.write_bytes(HOUSING.read_bytes() + b",".join([b"x"] * 18) + b"\r\n")
    with pytest.raises(Exception, match="(?i)malformed"):
        load_file(spark, path, bronze_schema)
    table = f"{bronze_schema}.contracts_housing"
    assert not spark.catalog.tableExists(table) or spark.table(table).isEmpty()


def test_loading_the_same_file_twice_does_not_duplicate(spark, bronze_schema):
    first = load_file(spark, HOUSING, bronze_schema)
    second = load_file(spark, HOUSING, bronze_schema)
    assert (first.loaded, second.loaded) == (True, False)
    assert spark.table(first.table).count() == 3


def test_new_file_is_appended_to_its_own_layout_table(spark, bronze_schema, tmp_path):
    # A space in the name checks that the skip works on encoded paths too.
    later = tmp_path / "housing 2025.csv"
    shutil.copy(HOUSING, later)
    for path in (HOUSING, later, later, POLICE):
        load_file(spark, path, bronze_schema)
    assert spark.table(f"{bronze_schema}.contracts_housing").count() == 6
    assert spark.table(f"{bronze_schema}.contracts_police").count() == 2
