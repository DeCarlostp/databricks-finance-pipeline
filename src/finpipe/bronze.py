"""Bronze layer: load raw contract disclosure CSVs as they are.

Every source column stays a string. The only additions are ``_source_file``
and ``_loaded_at``. Each department layout has its own table.
"""

import csv
import io
import re
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Every layout has this column, so it marks the header row. Some files have a
# legend above the header.
HEADER_MARKER = "award_contract_date"

# Spark 4 refuses windows-1252. ISO-8859-1 is the same except for bytes 0x80 to
# 0x9F (curly quotes, dashes), so those files are read as ISO-8859-1 and these
# characters are then swapped for the right ones.
_CP1252_BYTES = [
    b for b in range(0x80, 0xA0) if bytes([b]).decode("cp1252", errors="ignore")
]
_LATIN1_CHARS = bytes(_CP1252_BYTES).decode("latin-1")
_CP1252_CHARS = bytes(_CP1252_BYTES).decode("cp1252")

_ENVIRONMENT = (
    "description",
    "agency_dept_or_stat_body",
    "agency_address",
    "contract_description_name",
    "award_contract_date",
    "contract_value",
    "supplier_name",
    "supplier_address",
    "variation_to_contract_yes_no",
    "specific_confidentiality_provision_used",
    "procurement_method",
    "reason_for_use_of_limited_tendering",
    "form_of_contract",
    "number_of_offers_sought",
    "evaluation_criteria_and_weightings",
    "deliverables",
    "contract_milestones",
    "contract_performance_management",
    "contract_reference_number",
    "contract_category_group",
    "parent_contract_number_soa",
    "variation_comments",
    "commence_date",
    "supplier_abn",
    "finish_date",
)

# Bronze table name -> the exact columns of that department's layout.
LAYOUTS: dict[str, tuple[str, ...]] = {
    "contracts_housing": (
        "agency_name",
        "agency_address",
        "contract_description_name",
        "award_contract_date",
        "contract_value",
        "supplier_name",
        "supplier_address",
        "variation_to_contract_yes_no",
        "specific_confidentiality_provision_used",
        "procurement_method",
        "reason_for_limited_tender",
        "form_of_contract",
        "number_of_offers_sought",
        "evaluation_criteria_and_weightings",
        "deliverables",
        "contract_milestones",
        "contract_performance_management",
    ),
    "contracts_environment": _ENVIRONMENT,
    # Same template as environment, plus four columns with no heading.
    "contracts_police": _ENVIRONMENT
    + ("unnamed_26", "unnamed_27", "unnamed_28", "unnamed_29"),
    "contracts_energy": (
        "contract_id",
        "agency_name",
        "agency_address",
        "contract_description_name",
        "award_contract_date",
        "variation_to_contract_yes_no",
        "contract_value",
        "supplier_name",
        "supplier_address",
        "specific_confidentiality_provision_used",
        "procurement_method",
        "limited_tendering_reason",
        "form_of_contract",
        "number_of_offers_sought",
        "evaluation_criteria_and_weightings",
        "deliverables",
        "contract_milestones",
        "contract_performance_management",
        "contract_category_group",
        "parent_contract_number_soa",
        "commence_date",
        "supplier_abn",
        "finish_date",
    ),
}


class UnknownLayoutError(ValueError):
    """The file's header does not match any known department layout."""


@dataclass(frozen=True)
class RawFile:
    """What we need to know about a CSV before Spark reads it."""

    encoding: str
    header_index: int  # number of records above the header
    header: tuple[str, ...]  # column names exactly as published
    rows: list[list[str]]  # records below the header

    @property
    def columns(self) -> tuple[str, ...]:
        return clean_names(self.header)


@dataclass(frozen=True)
class LoadResult:
    table: str
    source_file: str
    loaded: bool  # False when the file was already in the table


def clean_names(header: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    """Turn published headings into names Delta accepts (no spaces or brackets)."""
    names = []
    for position, heading in enumerate(header, start=1):
        name = re.sub(r"[^a-z0-9]+", "_", heading.lower()).strip("_")
        names.append(name or f"unnamed_{position}")
    return tuple(names)


def inspect_csv(path: str | Path) -> RawFile:
    """Find the encoding and header row of a raw CSV."""
    data = Path(path).read_bytes()
    try:
        text, encoding = data.decode("utf-8-sig"), "UTF-8"
    except UnicodeDecodeError:
        # Excel on Windows saves CSVs in this encoding by default.
        text, encoding = data.decode("cp1252"), "windows-1252"

    # Blank lines are left out because Spark's CSV reader skips them too, and
    # header_index has to mean the same thing to both.
    records = [r for r in csv.reader(io.StringIO(text, newline="")) if r]
    for index, record in enumerate(records):
        if HEADER_MARKER in clean_names(record):
            return RawFile(encoding, index, tuple(record), records[index + 1 :])
    raise UnknownLayoutError(f"{path}: no header row with an award date column")


def detect_layout(path: str | Path, columns: tuple[str, ...]) -> str:
    """Return the bronze table name for a file's columns."""
    for table, expected in LAYOUTS.items():
        if columns == expected:
            return table
    raise UnknownLayoutError(f"{path}: columns match no known layout: {columns}")


def read_bronze(spark: SparkSession, path: str | Path) -> DataFrame:
    """Read one raw CSV with every column as a string, plus metadata columns."""
    raw = inspect_csv(path)
    schema = StructType([StructField(c, StringType()) for c in raw.columns])
    is_cp1252 = raw.encoding == "windows-1252"
    rows = (
        spark.read.schema(schema)
        .option("header", False)
        .option("encoding", "ISO-8859-1" if is_cp1252 else raw.encoding)
        .option("multiLine", True)  # some descriptions contain line breaks
        .option("escape", '"')  # CSVs write a quote inside a field as ""
        .option("mode", "FAILFAST")  # stop on a malformed row, never drop it
        .csv(str(path))
    )
    columns = [F.col(c) for c in raw.columns]
    if is_cp1252:
        columns = [
            F.translate(c, _LATIN1_CHARS, _CP1252_CHARS).alias(name)
            for c, name in zip(columns, raw.columns, strict=True)
        ]
    # A multiLine CSV is never split, so one file is one partition and this id
    # is the record's position in the file. It removes the header and anything
    # above it.
    return (
        rows.select(
            *columns,
            F.col("_metadata.file_path").alias("_source_file"),
            F.monotonically_increasing_id().alias("_position"),
        )
        .where(F.col("_position") > raw.header_index)
        .drop("_position")
        .withColumn("_loaded_at", F.current_timestamp())
    )


def load_file(spark: SparkSession, path: str | Path, schema: str) -> LoadResult:
    """Append one raw CSV to its bronze table, unless it is already there.

    ``schema`` is where the tables live, for example ``workspace.bronze``.
    """
    table = f"{schema}.{detect_layout(path, inspect_csv(path).columns)}"
    df = read_bronze(spark, path)

    first = df.select("_source_file").first()
    if first is None:
        raise ValueError(f"{path}: no rows below the header")
    source_file = first["_source_file"]

    if spark.catalog.tableExists(table):
        seen = spark.table(table).where(F.col("_source_file") == source_file)
        if not seen.isEmpty():
            return LoadResult(table, source_file, loaded=False)

    df.write.mode("append").saveAsTable(table)
    return LoadResult(table, source_file, loaded=True)
