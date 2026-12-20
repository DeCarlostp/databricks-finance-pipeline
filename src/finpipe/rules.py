"""Quality rules for silver contracts.

Each rule is a small function that returns a Spark column: a plain-English
reason when the row breaks the rule, otherwise null. Rules only read columns,
so they are pure and each one is tested on its own in tests/test_rules.py.

The columns they read are the ones ``finpipe.silver.parse`` produces:
supplier_name, raw_supplier_abn, supplier_abn, _abn_published,
raw_contract_value, contract_value, raw_award_date, award_date, and for the
duplicate and variation checks every column in ``BUSINESS_FIELDS``.

``is_variation_or_credit``, ``is_variation`` and ``is_value_not_stated`` are
not rules: they flag rows that stay in silver, so gold can report net totals
and contract histories and leave $0 rows out of averages.
"""

from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql import Column, Window
from pyspark.sql import functions as F

from finpipe.schema import BUSINESS_FIELDS

ERROR = "error"  # the row goes to quarantine
WARNING = "warning"  # the row stays in silver, with the warning listed

# Contract disclosure reports cover contracts over this amount.
DISCLOSURE_THRESHOLD = Decimal("10000")

# The ATO's weights for checking an ABN.
_ABN_WEIGHTS = (10, 1, 3, 5, 7, 9, 11, 13, 15, 17, 19)


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str
    check: Column  # the reason when the row fails, otherwise null


def missing_supplier_name() -> Column:
    return F.when(
        F.col("supplier_name").isNull(),
        F.lit("The supplier name is blank, so we can't tell who was paid."),
    )


def abn_checksum_ok(abn: Column) -> Column:
    """True when an 11-digit ABN passes the ATO checksum.

    Take 1 from the first digit, multiply each digit by its weight and add them
    up. A real ABN gives a total that divides by 89.
    """
    digits = [F.substring(abn, i + 1, 1).try_cast("int") for i in range(11)]
    digits[0] = digits[0] - 1
    total = sum(d * w for d, w in zip(digits, _ABN_WEIGHTS, strict=True))
    return abn.rlike(r"^\d{11}$") & (total % 89 == 0)


def invalid_abn() -> Column:
    raw, abn = F.col("raw_supplier_abn"), F.col("supplier_abn")
    return F.when(
        raw.isNotNull() & ~abn.rlike(r"^\d{11}$"),
        F.format_string("The supplier ABN '%s' is not 11 digits.", raw),
    ).when(
        raw.isNotNull() & ~abn_checksum_ok(abn),
        F.format_string(
            "The supplier ABN '%s' fails the ATO checksum, so it can't be a real ABN.",
            raw,
        ),
    )


def missing_abn() -> Column:
    """Only for sources that publish ABNs (``_abn_published``).

    A source with no ABN column, or with one that is blank on every row,
    publishes no ABNs. That is recorded once per source in docs/DECISIONS.md
    instead of a warning on every row. See ``finpipe.silver.abn_published_by_source``.
    """
    return F.when(
        F.col("_abn_published") & F.col("raw_supplier_abn").isNull(),
        F.lit("The supplier ABN is blank, though other rows in this file have one."),
    )


def value_not_parsed() -> Column:
    raw, value = F.col("raw_contract_value"), F.col("contract_value")
    return F.when(raw.isNull(), F.lit("The contract value is blank.")).when(
        value.isNull(),
        F.format_string(
            "The contract value '%s' can't be read as dollars and cents.", raw
        ),
    )


def value_not_stated() -> Column:
    """A warning. $0 is how departments publish a standing offer arrangement.

    A negative value is a variation or credit, and gets no warning.
    """
    return F.when(
        F.col("contract_value") == 0,
        F.lit(
            "The contract value is $0, which usually means a standing offer "
            "arrangement whose spending happens later through separate orders."
        ),
    )


def is_value_not_stated() -> Column:
    """True when the value is $0, so gold can leave the row out of averages."""
    return F.coalesce(F.col("contract_value") == 0, F.lit(False))


def value_below_threshold() -> Column:
    value = F.col("contract_value")
    return F.when(
        (value > 0) & (value < F.lit(DISCLOSURE_THRESHOLD)),
        F.format_string(
            "The contract value '%s' is under the $10,000 disclosure threshold, "
            "so it may not belong in this report.",
            F.col("raw_contract_value"),
        ),
    )


def date_not_parsed() -> Column:
    raw = F.col("raw_award_date")
    return F.when(raw.isNull(), F.lit("The award date is blank.")).when(
        F.col("award_date").isNull(),
        F.format_string("The award date '%s' isn't a real date we can read.", raw),
    )


def date_in_future(as_of: Column) -> Column:
    return F.when(
        F.col("award_date") > as_of,
        F.format_string(
            "The award date %s is after %s, the day this check ran.",
            F.date_format("award_date", "dd/MM/yyyy"),
            F.date_format(as_of, "dd/MM/yyyy"),
        ),
    )


def duplicate_contract() -> Column:
    """Reason for every copy of a contract after the first, per department.

    A row is a duplicate only when every business field (``BUSINESS_FIELDS``)
    matches another row's exactly, after trimming. The same contract ID with a
    different value or date is a variation and is kept (see ``is_variation``).
    The earliest loaded row is kept. Ties go by file name, then by content,
    so a rerun keeps the same row. Needs ``_loaded_at``, ``_source_file`` and
    ``_bronze_row`` as well as the business fields.
    """
    window = Window.partitionBy(*BUSINESS_FIELDS).orderBy(
        "_loaded_at", "_source_file", "_bronze_row"
    )
    kept_file = F.element_at(F.split(F.first("_source_file").over(window), "/"), -1)
    return F.when(
        F.row_number().over(window) > 1,
        F.format_string(
            "Every field matches another %s contract%s. The first copy (from %s) "
            "is kept in silver.",
            F.col("department"),
            F.when(
                F.col("contract_id").isNotNull(),
                F.format_string(" with contract ID %s", F.col("contract_id")),
            ).otherwise(""),
            kept_file,
        ),
    )


def is_variation_or_credit() -> Column:
    """True for a negative value: a variation that reduced a contract, or a credit."""
    return F.coalesce(F.col("contract_value") < 0, F.lit(False))


def is_variation() -> Column:
    """True for every row of a contract ID that has more than one value or date.

    Rows without a contract ID are never flagged: there is nothing to link them.
    """
    window = Window.partitionBy("department", "contract_id")
    versions = F.size(
        F.collect_set(F.struct("award_date", "contract_value")).over(window)
    )
    return F.col("contract_id").isNotNull() & (versions > 1)


def row_rules(as_of: Column) -> list[Rule]:
    """The rules checked on each row on its own, in the order they're reported.

    ``duplicate_contract`` is not here: it compares rows, and only rows that
    pass these errors take part (see ``finpipe.silver.check``).
    """
    return [
        Rule("missing_supplier_name", ERROR, missing_supplier_name()),
        Rule("invalid_abn", ERROR, invalid_abn()),
        Rule("value_not_parsed", ERROR, value_not_parsed()),
        Rule("date_not_parsed", ERROR, date_not_parsed()),
        Rule("date_in_future", ERROR, date_in_future(as_of)),
        Rule("missing_abn", WARNING, missing_abn()),
        Rule("value_not_stated", WARNING, value_not_stated()),
        Rule("value_below_threshold", WARNING, value_below_threshold()),
    ]


def issue(name: str, severity: str, reason: Column) -> Column:
    return F.struct(
        F.lit(name).alias("rule"),
        F.lit(severity).alias("severity"),
        reason.alias("reason"),
    )


def find_issues(rules: list[Rule]) -> Column:
    """An array with one (rule, severity, reason) struct per rule the row breaks."""
    found = F.array(
        *(
            F.when(r.check.isNotNull(), issue(r.name, r.severity, r.check))
            for r in rules
        )
    )
    return F.filter(found, lambda i: i.isNotNull())
