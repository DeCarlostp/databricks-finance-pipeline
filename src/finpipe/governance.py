"""Unity Catalog documentation: table comments, gold column comments, table tags.

Everything here is plain Python that builds SQL strings, so it is tested
without Databricks. ``notebooks/04_governance.py`` reads what the catalog holds
now, asks :func:`plan` for the statements that would bring it in line with
:data:`DOCS`, runs them, and then checks that the plan is empty. A second run
finds nothing to change and runs nothing.

The grants are not here: they are in ``sql/grants.sql`` and are not run by any
notebook, because Free Edition has one user and no groups to grant to.
"""

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass, field

from finpipe.bronze import LAYOUTS

# --- what the catalog should say --------------------------------------------

SOURCE = "QLD contract disclosures"
LICENCE = "CC BY 4.0"

# The full SQL for the column comments in gold.
_MONEY = "AUD, DECIMAL(18,2)."
_SHARE = "A fraction from 0 to 1, DECIMAL(5,4): 0.1234 is 12.34%."
_FY = (
    "Queensland financial year of award_date, 1 July to 30 June, as 2023-24. "
    "A few years hold only one or two older contracts disclosed in a later "
    "report."
)
_DEPARTMENT = "Housing, Environment, Police (includes IGEM) or Energy."
_CONTRACTS = (
    "Number of silver contracts, including credits and $0 rows (usually "
    "standing offer arrangements)."
)
_SOURCE_NOTE = (
    "Source: Queensland Government contract disclosure reports on "
    "data.qld.gov.au, CC BY 4.0. See docs/SOURCES.md."
)
_SOLE_TRADERS = (
    "Has supplier names, and some suppliers may be sole traders (a person's name)."
)


def _bronze(department: str, details: str) -> str:
    return (
        f"Bronze: {department} contract disclosure rows as published, one row "
        "per CSV record. Every source column is text exactly as in the file; "
        "empty cells are null. _source_file and _loaded_at are added. Append "
        f"only: rows are never edited or deleted. {details} {_SOLE_TRADERS} "
        f"{_SOURCE_NOTE}"
    )


@dataclass(frozen=True)
class TableDoc:
    schema: str
    table: str
    comment: str
    tags: dict[str, str]
    columns: dict[str, str] = field(default_factory=dict)  # gold only


def _tags(layer: str, sole_traders: bool) -> dict[str, str]:
    return {
        "layer": layer,
        "source": SOURCE,
        "licence": LICENCE,
        "contains_sole_traders": "true" if sole_traders else "false",
    }


BRONZE = {
    "contracts_housing": _bronze(
        "Department of Housing, Local Government, Planning and Public Works",
        "This layout has no supplier ABN and no contract ID.",
    ),
    "contracts_environment": _bronze(
        "Department of the Environment, Tourism, Science and Innovation",
        "The ABN and contract reference columns are always empty. Values "
        "include negatives (credits or reduced variations) and $0 rows, most "
        "of them standing offer arrangements.",
    ),
    "contracts_police": _bronze(
        "Queensland Police Service, which also files IGEM's contracts,",
        "The 9 title and legend records above the CSV header are not loaded. "
        "Four columns with no heading are kept as unnamed_26 to unnamed_29. "
        "The ABN and contract reference columns are always empty.",
    ),
    "contracts_energy": _bronze(
        "Department of Energy and Climate",
        "The file is Windows-1252 and is converted to Unicode on load. Most "
        "rows have a supplier ABN, written with commas as in the file. Values "
        "include negatives (credits or reduced variations).",
    ),
}

SILVER = {
    "contracts": (
        "Silver: every department's contracts in one schema, typed and "
        "checked. One row per bronze row that passed every error rule; the "
        "others are in contracts_quarantine, so bronze = contracts + "
        "quarantine for each department. contract_value is AUD, "
        "DECIMAL(18,2). A negative value is a credit or a reduced variation "
        "(is_variation_or_credit). A $0 value is usually a standing offer "
        "arrangement, where spending happens through later orders "
        "(is_value_not_stated). Warnings such as a missing ABN or a value "
        "under $10,000 stay on the row in quality_warnings. supplier_abn is "
        "11 digits, published by Energy only. Rebuilt from bronze on every "
        f"run. {_SOLE_TRADERS} {_SOURCE_NOTE}"
    ),
    "contracts_quarantine": (
        "Silver: bronze rows that failed an error rule, such as "
        "duplicate_contract or invalid_abn. Each row has the first rule that "
        "failed, its severity, a plain-English reason, every issue found, and "
        "the bronze row as published in _bronze_row (JSON), so it can be "
        "checked and reprocessed. Nothing is dropped: every bronze row is in "
        "exactly one of contracts or contracts_quarantine. Rebuilt from "
        f"bronze on every run. {_SOLE_TRADERS} Supplier ABNs are in "
        f"supplier_abn, raw_supplier_abn and inside _bronze_row. {_SOURCE_NOTE}"
    ),
}

_GOLD_NOTE = (
    "Built from silver.contracts and rebuilt on every run. No supplier names or ABNs."
)

GOLD: dict[str, tuple[str, dict[str, str]]] = {
    "spend_by_department_year": (
        "Gold: contracts and spend per department and Queensland financial "
        "year. net_value = gross_value + credits on every row. The rows add "
        "up to silver.contracts, which 03_gold checks on every run. Each "
        "source file covers a different period, so a year is not always a "
        f"full year of a department's spending. {_GOLD_NOTE}",
        {
            "department": _DEPARTMENT,
            "financial_year": _FY,
            "contracts": _CONTRACTS,
            "gross_value": f"Sum of positive contract values. {_MONEY}",
            "credits": (
                "Sum of negative values: credits and variations that reduced "
                f"a contract. Zero or below. {_MONEY}"
            ),
            "net_value": f"gross_value + credits. {_MONEY}",
            "value_not_stated": (
                "How many of the contracts have a $0 value, usually a standing "
                "offer arrangement. They are counted in contracts but add "
                "nothing to the values."
            ),
        },
    ),
    "spend_by_category_band": (
        "Gold: contracts and value per department, contract category and "
        "size band, all years together. The rows add up to silver.contracts. "
        f"{_GOLD_NOTE}",
        {
            "department": _DEPARTMENT,
            "contract_category": (
                "Contract category as published, or Not stated when the "
                "source leaves it blank. Housing publishes no category."
            ),
            "size_band": (
                "Credit (below $0), Value not stated ($0), Under $10k, "
                "$10k-100k, $100k-1M, $1M-10M, $10M+. Each band includes its "
                "lower bound, so $10,000 is in $10k-100k."
            ),
            "size_band_order": "1 (Credit) to 7 ($10M+), for sorting a chart.",
            "contracts": _CONTRACTS,
            "total_value": f"Net sum of contract values in the group. {_MONEY}",
            "average_value": (
                "Average contract value, leaving out $0 rows; null for the "
                f"Value not stated band. {_MONEY}"
            ),
        },
    ),
    "procurement_method_mix": (
        "Gold: contracts and value per department, financial year and "
        "procurement method, with shares of the year. Caveat: most rows "
        "publish no method (94.7% of the raw rows), so they are in the Not "
        "published row, and its share_of_contracts is the part of the year "
        "with no method. Read every other share next to it. See "
        "docs/DECISIONS.md. The rows add up to silver.contracts. "
        f"{_GOLD_NOTE}",
        {
            "department": _DEPARTMENT,
            "financial_year": _FY,
            "procurement_method": (
                "Open, Selective or Limited, with spellings merged; Not "
                "published when blank. N/A and Limited Market are kept as "
                "published."
            ),
            "contracts": _CONTRACTS,
            "value": (
                f"Net sum of contract values, so the table adds up to silver. {_MONEY}"
            ),
            "gross_value": (
                "Sum of positive values; share_of_value is worked out from "
                f"it. {_MONEY}"
            ),
            "share_of_contracts": (
                "contracts / all contracts in the department's year, "
                f"including those with no published method. {_SHARE}"
            ),
            "share_of_value": (
                "gross_value / the year's gross value, including contracts "
                "with no published method. Null when the year's gross value "
                f"is 0. {_SHARE}"
            ),
        },
    ),
    "supplier_concentration": (
        "Gold: how many suppliers each department used in a financial year, "
        "and the share of its gross value that went to its 10 largest. "
        "Suppliers are matched on name (upper case, spaces collapsed), "
        "because most sources publish no ABN, so one supplier written two "
        "ways counts twice. With 10 suppliers or fewer the share is always "
        "1; the dashboard leaves those years out. Counts and shares only: no "
        "supplier is named.",
        {
            "department": _DEPARTMENT,
            "financial_year": _FY,
            "distinct_suppliers": (
                "Suppliers with at least one contract in the year, matched on "
                "name. Includes suppliers with only credits or $0 contracts."
            ),
            "top_10_share_of_value": (
                "Gross value of the 10 suppliers with the most gross value, "
                f"divided by the year's gross value. {_SHARE}"
            ),
        },
    ),
}

DOCS: tuple[TableDoc, ...] = (
    *(
        TableDoc("bronze", t, c, _tags("bronze", sole_traders=True))
        for t, c in BRONZE.items()
    ),
    *(
        TableDoc("silver", t, c, _tags("silver", sole_traders=True))
        for t, c in SILVER.items()
    ),
    *(
        TableDoc("gold", t, c, _tags("gold", sole_traders=False), cols)
        for t, (c, cols) in GOLD.items()
    ),
)

assert set(BRONZE) == set(LAYOUTS), "every bronze layout needs a comment"


# --- SQL --------------------------------------------------------------------


def sql_string(text: str) -> str:
    """A Spark SQL string literal. Backslashes and quotes are escaped."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def identifier(*parts: str) -> str:
    """`catalog`.`schema`.`table`, with any backtick doubled."""
    return ".".join("`" + p.replace("`", "``") + "`" for p in parts)


def comment_table_sql(catalog: str, doc: TableDoc) -> str:
    return (
        f"COMMENT ON TABLE {identifier(catalog, doc.schema, doc.table)} "
        f"IS {sql_string(doc.comment)}"
    )


def comment_column_sql(catalog: str, doc: TableDoc, column: str) -> str:
    return (
        f"ALTER TABLE {identifier(catalog, doc.schema, doc.table)} "
        f"ALTER COLUMN {identifier(column)} "
        f"COMMENT {sql_string(doc.columns[column])}"
    )


def set_tags_sql(catalog: str, doc: TableDoc, keys: Iterable[str]) -> str:
    pairs = ", ".join(f"{sql_string(k)} = {sql_string(doc.tags[k])}" for k in keys)
    return (
        f"ALTER TABLE {identifier(catalog, doc.schema, doc.table)} SET TAGS ({pairs})"
    )


# --- the column mask on silver.contracts.supplier_abn ------------------------

ENGINEERS = "engineers"
ABN_MASK_FUNCTION = "mask_supplier_abn"
MASKED = "[masked]"
MASKED_COLUMN = ("silver", "contracts", "supplier_abn")

# Members of the engineers group see the ABN. Everyone else sees [masked] where
# there is an ABN, and null where the source published none, so a hidden ABN
# and a missing one can still be told apart.
_MASK_BODY = (
    "CASE WHEN abn IS NULL THEN NULL "
    f"WHEN is_account_group_member({sql_string(ENGINEERS)}) THEN abn "
    f"ELSE {sql_string(MASKED)} END"
)
# The function's comment ends with a fingerprint of its body. The catalog may
# store the body in its own format, but it keeps the comment as written, so
# comparing comments says whether the function in the catalog is this one.
MASK_FUNCTION_COMMENT = (
    "Shows supplier_abn only to the engineers group: some suppliers may be "
    f"sole traders. Body {hashlib.sha256(_MASK_BODY.encode()).hexdigest()[:12]}."
)


def mask_function_name(catalog: str) -> str:
    """catalog.silver.mask_supplier_abn, unquoted, as information_schema has it."""
    return f"{catalog}.silver.{ABN_MASK_FUNCTION}"


def create_mask_function_sql(catalog: str) -> str:
    return (
        f"CREATE OR REPLACE FUNCTION "
        f"{identifier(catalog, 'silver', ABN_MASK_FUNCTION)}(abn STRING) "
        f"RETURNS STRING COMMENT {sql_string(MASK_FUNCTION_COMMENT)} "
        f"RETURN {_MASK_BODY}"
    )


def set_mask_sql(catalog: str) -> str:
    schema, table, column = MASKED_COLUMN
    return (
        f"ALTER TABLE {identifier(catalog, schema, table)} "
        f"ALTER COLUMN {identifier(column)} "
        f"SET MASK {identifier(catalog, 'silver', ABN_MASK_FUNCTION)}"
    )


# --- what the catalog says now, and what to change ---------------------------

TableKey = tuple[str, str]  # (schema, table)


@dataclass(frozen=True)
class Current:
    """What the catalog holds now, read from its information_schema."""

    table_comments: dict[TableKey, str | None]  # also says which tables exist
    column_comments: dict[tuple[str, str, str], str | None]
    tags: dict[TableKey, dict[str, str]]
    # (schema, table, column) -> mask function as catalog.schema.name
    masks: dict[tuple[str, str, str], str] = field(default_factory=dict)
    # (schema, function name) -> the function's comment
    functions: dict[tuple[str, str], str | None] = field(default_factory=dict)


SCHEMAS = ("bronze", "silver", "gold")


def current_queries(catalog: str) -> dict[str, str]:
    """The information_schema queries whose rows :func:`current_from_rows` reads."""
    info = identifier(catalog, "information_schema")
    schemas = ", ".join(sql_string(s) for s in SCHEMAS)
    return {
        "tables": (
            f"SELECT table_schema, table_name, comment FROM {info}.tables "
            f"WHERE table_schema IN ({schemas})"
        ),
        "columns": (
            f"SELECT table_schema, table_name, column_name, comment "
            f"FROM {info}.columns WHERE table_schema IN ({schemas})"
        ),
        "tags": (
            f"SELECT schema_name, table_name, tag_name, tag_value "
            f"FROM {info}.table_tags WHERE schema_name IN ({schemas})"
        ),
        "masks": (
            # Free Edition's column_masks has no mask_catalog or mask_schema
            # columns, only mask_name; see mask_full_name.
            f"SELECT table_catalog, table_schema, table_name, column_name, "
            f"mask_name FROM {info}.column_masks "
            f"WHERE table_schema IN ({schemas})"
        ),
        "functions": (
            f"SELECT routine_schema, routine_name, comment FROM {info}.routines "
            f"WHERE routine_schema IN ({schemas})"
        ),
    }


def mask_full_name(table_catalog: str, table_schema: str, mask_name: str) -> str:
    """The mask function as catalog.schema.name, unquoted.

    ``information_schema.column_masks.mask_name`` may hold the full three-part
    name or only part of it. Missing parts are taken from the masked table:
    a bare name is read as a function in the table's own catalog and schema,
    and schema.name as one in the table's catalog. Backticks are removed.
    """
    parts = [p.strip("`") for p in mask_name.split(".")]
    if len(parts) == 1:
        parts = [table_catalog, table_schema, *parts]
    elif len(parts) == 2:
        parts = [table_catalog, *parts]
    return ".".join(parts)


def current_from_rows(
    tables: Iterable[tuple],
    columns: Iterable[tuple],
    tags: Iterable[tuple],
    masks: Iterable[tuple] = (),
    functions: Iterable[tuple] = (),
) -> Current:
    """Build :class:`Current` from the rows of the queries, as tuples."""
    tag_map: dict[TableKey, dict[str, str]] = {}
    for schema, table, name, value in tags:
        tag_map.setdefault((schema, table), {})[name] = value
    return Current(
        table_comments={(s, t): c for s, t, c in tables},
        column_comments={(s, t, col): c for s, t, col, c in columns},
        tags=tag_map,
        masks={(s, t, col): mask_full_name(cat, s, mn) for cat, s, t, col, mn in masks},
        functions={(s, name): c for s, name, c in functions},
    )


def missing_tables(current: Current, docs: Iterable[TableDoc] = DOCS) -> list[str]:
    """Documented tables that are not in the catalog, as schema.table."""
    return [
        f"{d.schema}.{d.table}"
        for d in docs
        if (d.schema, d.table) not in current.table_comments
    ]


def missing_columns(current: Current, docs: Iterable[TableDoc] = DOCS) -> list[str]:
    """Documented columns that a table in the catalog doesn't have."""
    return [
        f"{d.schema}.{d.table}.{col}"
        for d in docs
        if (d.schema, d.table) in current.table_comments
        for col in d.columns
        if (d.schema, d.table, col) not in current.column_comments
    ]


def plan(catalog: str, current: Current, docs: Iterable[TableDoc] = DOCS) -> list[str]:
    """The comment and tag statements that make the catalog match ``docs``.

    A comment or tag that already has the right value gives no statement, so
    when the catalog already matches the plan is empty. Tables or columns that
    don't exist are skipped (see :func:`missing_tables`). Tags with keys not in
    ``docs`` are left alone, so a tag someone added by hand stays.
    """
    statements = []
    for doc in docs:
        key = (doc.schema, doc.table)
        if key not in current.table_comments:
            continue
        if current.table_comments[key] != doc.comment:
            statements.append(comment_table_sql(catalog, doc))
        for col, comment in doc.columns.items():
            have = (doc.schema, doc.table, col)
            if have in current.column_comments and (
                current.column_comments[have] != comment
            ):
                statements.append(comment_column_sql(catalog, doc, col))
        tags_now = current.tags.get(key, {})
        changed = [k for k, v in doc.tags.items() if tags_now.get(k) != v]
        if changed:
            statements.append(set_tags_sql(catalog, doc, changed))
    return statements


def mask_plan(catalog: str, current: Current) -> list[str]:
    """The statements that put the ABN mask on silver.contracts.supplier_abn.

    Empty when the function in the catalog is this version (its comment
    matches) and the column already has it as its mask. On Free Edition,
    rebuilding silver keeps the mask, so this is empty after a rebuild; in a
    workspace where the rebuild drops it, this puts it back. Nothing if
    silver.contracts isn't in the catalog.
    """
    schema, table, _ = MASKED_COLUMN
    if (schema, table) not in current.table_comments:
        return []
    statements = []
    function = mask_function_name(catalog)
    if current.functions.get(("silver", ABN_MASK_FUNCTION)) != MASK_FUNCTION_COMMENT:
        statements.append(create_mask_function_sql(catalog))
    if current.masks.get(MASKED_COLUMN, "").lower() != function.lower():
        statements.append(set_mask_sql(catalog))
    return statements
