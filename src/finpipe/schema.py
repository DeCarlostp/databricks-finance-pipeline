"""The conformed silver schema, and how each bronze layout maps onto it.

The mappings are plain data: for every bronze table, a dict from silver column
to the bronze column that feeds it. ``None`` means that layout does not publish
the field, so silver stores null. Parsing (dates, money, ABNs) is the same for
every layout and lives in ``finpipe.silver``.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MONEY = DecimalType(18, 2)

# Bronze table -> the department name stored in silver. Police also files
# IGEM's contracts, so the source agency is kept in its own column.
DEPARTMENTS: dict[str, str] = {
    "contracts_housing": "Housing",
    "contracts_environment": "Environment",
    "contracts_police": "Police",
    "contracts_energy": "Energy",
}

# Silver text columns that come straight from one bronze column (after a trim).
# The three raw_* columns are parsed into award_date, contract_value and
# supplier_abn by finpipe.silver.
MAPPED_COLUMNS = (
    "agency",
    "contract_id",
    "supplier_name",
    "raw_supplier_abn",
    "description",
    "raw_award_date",
    "raw_contract_value",
    "procurement_method",
    "limited_tender_reason",
    "contract_category",
)

# Bronze table -> {silver column: bronze column, or None if not published}.
COLUMN_MAPPINGS: dict[str, dict[str, str | None]] = {
    "contracts_housing": {
        "agency": "agency_name",
        "contract_id": None,
        "supplier_name": "supplier_name",
        "raw_supplier_abn": None,
        "description": "contract_description_name",
        "raw_award_date": "award_contract_date",
        "raw_contract_value": "contract_value",
        "procurement_method": "procurement_method",
        "limited_tender_reason": "reason_for_limited_tender",
        "contract_category": None,
    },
    "contracts_environment": {
        "agency": "agency_dept_or_stat_body",
        "contract_id": "contract_reference_number",
        "supplier_name": "supplier_name",
        "raw_supplier_abn": "supplier_abn",
        "description": "contract_description_name",
        "raw_award_date": "award_contract_date",
        "raw_contract_value": "contract_value",
        "procurement_method": "procurement_method",
        "limited_tender_reason": "reason_for_use_of_limited_tendering",
        "contract_category": "contract_category_group",
    },
    # Same template as Environment. The four unnamed columns are not mapped.
    "contracts_police": {
        "agency": "agency_dept_or_stat_body",
        "contract_id": "contract_reference_number",
        "supplier_name": "supplier_name",
        "raw_supplier_abn": "supplier_abn",
        "description": "contract_description_name",
        "raw_award_date": "award_contract_date",
        "raw_contract_value": "contract_value",
        "procurement_method": "procurement_method",
        "limited_tender_reason": "reason_for_use_of_limited_tendering",
        "contract_category": "contract_category_group",
    },
    "contracts_energy": {
        "agency": "agency_name",
        "contract_id": "contract_id",
        "supplier_name": "supplier_name",
        "raw_supplier_abn": "supplier_abn",
        "description": "contract_description_name",
        "raw_award_date": "award_contract_date",
        "raw_contract_value": "contract_value",
        "procurement_method": "procurement_method",
        "limited_tender_reason": "limited_tendering_reason",
        "contract_category": "contract_category_group",
    },
}

# The fields that describe a contract. Two rows are duplicates only when all of
# these match.
BUSINESS_FIELDS = (
    "department",
    "agency",
    "contract_id",
    "supplier_name",
    "supplier_abn",
    "description",
    "award_date",
    "contract_value",
    "procurement_method",
    "limited_tender_reason",
    "contract_category",
)

ISSUE = StructType(
    [
        StructField("rule", StringType()),
        StructField("severity", StringType()),  # "error" or "warning"
        StructField("reason", StringType()),
    ]
)

# workspace.silver.contracts
CONTRACTS = StructType(
    [
        StructField("department", StringType()),
        StructField("agency", StringType()),
        StructField("contract_id", StringType()),
        StructField("supplier_name", StringType()),
        StructField("supplier_abn", StringType()),  # 11 digits, no spaces
        StructField("description", StringType()),
        StructField("award_date", DateType()),
        StructField("contract_value", MONEY),  # AUD
        StructField("procurement_method", StringType()),
        StructField("limited_tender_reason", StringType()),
        StructField("contract_category", StringType()),
        # Negative value: a variation that reduced the contract, or a credit.
        StructField("is_variation_or_credit", BooleanType()),
        # The contract ID has more than one value or award date in silver.
        StructField("is_variation", BooleanType()),
        # The value is $0: usually a standing offer arrangement, with spending
        # through later orders. Gold leaves these out of averages and bands.
        StructField("is_value_not_stated", BooleanType()),
        StructField("quality_warnings", ArrayType(ISSUE)),
        StructField("_source_file", StringType()),
        StructField("_loaded_at", TimestampType()),
        StructField("_row_hash", StringType()),  # fingerprint of the bronze row
    ]
)

# Set only on rows that pass, so not in quarantine.
_SILVER_ONLY = (
    "is_variation_or_credit",
    "is_variation",
    "is_value_not_stated",
    "quality_warnings",
)

# workspace.silver.contracts_quarantine: the same columns (parsed where
# possible), the first error that sent the row here, every issue found, and the
# bronze row as published so it can be checked or reprocessed.
QUARANTINE = StructType(
    [
        *(f for f in CONTRACTS.fields if f.name not in _SILVER_ONLY),
        StructField("rule", StringType()),
        StructField("severity", StringType()),
        StructField("reason", StringType()),
        StructField("quality_issues", ArrayType(ISSUE)),
        StructField("raw_award_date", StringType()),
        StructField("raw_contract_value", StringType()),
        StructField("raw_supplier_abn", StringType()),
        StructField("_bronze_table", StringType()),
        StructField("_bronze_row", StringType()),  # JSON of every bronze column
    ]
)
