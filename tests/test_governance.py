import csv
import re
from pathlib import Path

import pytest
from test_gold import FIXTURE, silver_rows

from finpipe import gold, governance
from finpipe.bronze import LAYOUTS
from finpipe.governance import DOCS, Current, TableDoc

GRANTS = Path(__file__).parent.parent / "sql" / "grants.sql"
CATALOG = "workspace"


def docs_in(schema):
    return {d.table: d for d in DOCS if d.schema == schema}


def matching_current(docs=DOCS):
    """A catalog that already holds every comment and tag."""
    return Current(
        table_comments={(d.schema, d.table): d.comment for d in docs},
        column_comments={
            (d.schema, d.table, col): c for d in docs for col, c in d.columns.items()
        },
        tags={(d.schema, d.table): dict(d.tags) for d in docs},
    )


def bare_current(docs=DOCS):
    """Every table and column exists, with no comments and no tags."""
    return Current(
        table_comments={(d.schema, d.table): None for d in docs},
        column_comments={
            (d.schema, d.table, col): None for d in docs for col in d.columns
        },
        tags={},
    )


# --- what is documented ------------------------------------------------------


def test_every_table_is_documented():
    assert set(docs_in("bronze")) == set(LAYOUTS)
    assert set(docs_in("silver")) == {"contracts", "contracts_quarantine"}
    assert set(docs_in("gold")) == set(gold.TABLES)


def test_gold_column_comments_match_the_built_tables(spark):
    with FIXTURE.open(newline="") as f:
        built = gold.build_gold(silver_rows(spark, list(csv.DictReader(f))))
    for table, doc in docs_in("gold").items():
        assert list(doc.columns) == getattr(built, table).columns, table


def test_only_gold_has_column_comments():
    assert all(not d.columns for d in DOCS if d.schema != "gold")
    assert all(c.strip() for d in DOCS for c in d.columns.values())


def test_tags_per_layer():
    for d in DOCS:
        assert d.tags == {
            "layer": d.schema,
            "source": "QLD contract disclosures",
            "licence": "CC BY 4.0",
            "contains_sole_traders": "false" if d.schema == "gold" else "true",
        }


def test_tag_keys_use_safe_characters():
    """Unity Catalog refuses some punctuation in tag keys."""
    for d in DOCS:
        for key in d.tags:
            assert re.fullmatch(r"[a-z_]+", key), key


def test_comments_carry_the_caveats():
    gold_docs = docs_in("gold")
    assert "94.7%" in gold_docs["procurement_method_mix"].comment
    assert "Not published" in gold_docs["procurement_method_mix"].comment
    assert (
        "standing offer"
        in gold_docs["spend_by_department_year"].columns["value_not_stated"]
    )
    assert "matched on name" in gold_docs["supplier_concentration"].comment
    for d in DOCS:
        if d.schema in ("bronze", "silver"):
            assert "sole traders" in d.comment, d.table
    for d in docs_in("gold").values():
        for col, comment in d.columns.items():
            if (
                col.endswith("value")
                and "share" not in col
                and col != "value_not_stated"
            ):
                assert "AUD, DECIMAL(18,2)" in comment, (d.table, col)
            if "share" in col:
                assert "DECIMAL(5,4)" in comment, (d.table, col)


# --- SQL strings -------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    ["plain", "department's year", "a \\ backslash", "quote ' and \\' both", "$0"],
)
def test_sql_string_round_trips_through_the_parser(spark, text):
    assert spark.sql(f"SELECT {governance.sql_string(text)}").first()[0] == text


def test_every_comment_round_trips_through_the_parser(spark):
    texts = [d.comment for d in DOCS] + [c for d in DOCS for c in d.columns.values()]
    literals = ", ".join(governance.sql_string(t) for t in texts)
    assert list(spark.sql(f"SELECT {literals}").first()) == texts


def test_identifier_quotes_each_part():
    assert governance.identifier("workspace", "gold", "t") == "`workspace`.`gold`.`t`"
    assert governance.identifier("odd`name") == "`odd``name`"


def test_statement_shapes():
    doc = TableDoc("gold", "t", "It's a table", {"layer": "gold"}, {"c": "A col"})
    assert governance.comment_table_sql("w", doc) == (
        "COMMENT ON TABLE `w`.`gold`.`t` IS 'It\\'s a table'"
    )
    assert governance.comment_column_sql("w", doc, "c") == (
        "ALTER TABLE `w`.`gold`.`t` ALTER COLUMN `c` COMMENT 'A col'"
    )
    assert governance.set_tags_sql("w", doc, ["layer"]) == (
        "ALTER TABLE `w`.`gold`.`t` SET TAGS ('layer' = 'gold')"
    )


def test_comment_statements_run_on_spark(spark):
    """COMMENT ON TABLE and ALTER COLUMN COMMENT parse and apply. (SET TAGS is
    Databricks only, so it can't run here.)"""
    spark.sql("CREATE DATABASE gold")
    try:
        doc = docs_in("gold")["supplier_concentration"]
        spark.sql(
            "CREATE TABLE gold.supplier_concentration (department STRING, "
            "financial_year STRING, distinct_suppliers BIGINT, "
            "top_10_share_of_value DECIMAL(5,4)) USING parquet"
        )
        spark.sql(governance.comment_table_sql("spark_catalog", doc))
        for col in doc.columns:
            spark.sql(governance.comment_column_sql("spark_catalog", doc, col))

        described = {
            r.col_name: r.data_type
            for r in spark.sql(
                "DESCRIBE TABLE EXTENDED gold.supplier_concentration"
            ).collect()
        }
        assert described["Comment"] == doc.comment
        columns = spark.catalog.listColumns("gold.supplier_concentration")
        assert {c.name: c.description for c in columns} == doc.columns
    finally:
        spark.sql("DROP DATABASE gold CASCADE")


# --- planning ----------------------------------------------------------------


def test_plan_on_a_bare_catalog_sets_everything():
    statements = governance.plan(CATALOG, bare_current())
    columns = sum(len(d.columns) for d in DOCS)
    assert len(statements) == 2 * len(DOCS) + columns
    assert sum(s.startswith("COMMENT ON TABLE") for s in statements) == len(DOCS)
    assert sum("SET TAGS" in s for s in statements) == len(DOCS)
    assert sum("ALTER COLUMN" in s for s in statements) == columns


def test_plan_is_empty_when_the_catalog_already_matches():
    """Running the notebook twice: the second run has nothing to do."""
    assert governance.plan(CATALOG, matching_current()) == []


def test_plan_changes_only_what_differs():
    current = matching_current()
    current.table_comments[("silver", "contracts")] = "old text"
    current.column_comments[("gold", "supplier_concentration", "department")] = None
    current.tags[("gold", "procurement_method_mix")]["licence"] = "wrong"
    current.tags[("gold", "procurement_method_mix")]["owner"] = "added by hand"
    del current.tags[("bronze", "contracts_energy")]["layer"]

    assert governance.plan(CATALOG, current) == [
        "ALTER TABLE `workspace`.`bronze`.`contracts_energy` "
        "SET TAGS ('layer' = 'bronze')",
        governance.comment_table_sql(CATALOG, docs_in("silver")["contracts"]),
        "ALTER TABLE `workspace`.`gold`.`procurement_method_mix` "
        "SET TAGS ('licence' = 'CC BY 4.0')",
        governance.comment_column_sql(
            CATALOG, docs_in("gold")["supplier_concentration"], "department"
        ),
    ]


def test_missing_tables_and_columns_are_reported_not_planned():
    current = matching_current()
    del current.table_comments[("bronze", "contracts_police")]
    del current.column_comments[("gold", "spend_by_department_year", "credits")]

    assert governance.missing_tables(current) == ["bronze.contracts_police"]
    assert governance.missing_columns(current) == [
        "gold.spend_by_department_year.credits"
    ]
    assert governance.plan(CATALOG, current) == []


def test_current_from_rows():
    current = governance.current_from_rows(
        tables=[("gold", "a", "c"), ("gold", "b", None)],
        columns=[("gold", "a", "x", None)],
        tags=[("gold", "a", "layer", "gold"), ("gold", "a", "licence", "CC BY 4.0")],
    )
    assert current.table_comments == {("gold", "a"): "c", ("gold", "b"): None}
    assert current.column_comments == {("gold", "a", "x"): None}
    assert current.tags == {("gold", "a"): {"layer": "gold", "licence": "CC BY 4.0"}}


def test_current_queries_read_only_the_pipeline_schemas():
    for sql in governance.current_queries(CATALOG).values():
        assert sql.startswith("SELECT ")
        assert "`workspace`.`information_schema`." in sql
        assert "IN ('bronze', 'silver', 'gold')" in sql


# --- column mask -------------------------------------------------------------


def test_abn_mask_sql():
    create, apply = governance.abn_mask_sql(CATALOG)
    assert create.startswith(
        "CREATE OR REPLACE FUNCTION `workspace`.`silver`.`mask_supplier_abn`"
    )
    assert "is_account_group_member('engineers')" in create
    assert apply == (
        "ALTER TABLE `workspace`.`silver`.`contracts` ALTER COLUMN "
        "`supplier_abn` SET MASK `workspace`.`silver`.`mask_supplier_abn`"
    )


@pytest.mark.parametrize(
    ("engineer", "abn", "seen"),
    [
        (True, "51824753556", "51824753556"),
        (False, "51824753556", "[masked]"),
        (False, None, None),
        (True, None, None),
    ],
)
def test_abn_mask_logic(spark, engineer, abn, seen):
    """The mask's CASE expression, with the group check replaced by a constant
    (is_account_group_member exists only in Databricks)."""
    create = governance.abn_mask_sql(CATALOG)[0]
    body = create.split(" RETURN ", 1)[1].replace(
        "is_account_group_member('engineers')", str(engineer).lower()
    )
    df = spark.createDataFrame([(abn,)], "abn string")
    assert df.selectExpr(f"{body} AS seen").first().seen == seen


# --- grants ------------------------------------------------------------------


def grant_statements():
    """(privileges, object, group, comment above it) for each GRANT."""
    found, comment = [], []
    for line in GRANTS.read_text().splitlines():
        if line.startswith("--"):
            comment.append(line)
        elif line.startswith("GRANT"):
            m = re.fullmatch(r"GRANT (.+) ON (\w+ [\w.]+) TO `(\w+)`;", line)
            assert m, line
            privileges = {p.strip() for p in m.group(1).split(",")}
            found.append((privileges, m.group(2), m.group(3), comment))
            comment = []
        elif not line.strip():
            continue
    return found


def test_every_grant_has_a_comment_saying_why():
    grants = grant_statements()
    assert grants
    for _, obj, group, comment in grants:
        assert comment, f"no comment above the grant on {obj} to {group}"


def test_engineers_grants():
    grants = {obj: p for p, obj, g, _ in grant_statements() if g == "engineers"}
    assert grants["SCHEMA workspace.bronze"] == {"USE SCHEMA", "SELECT", "MODIFY"}
    assert grants["SCHEMA workspace.silver"] == {"USE SCHEMA", "SELECT", "MODIFY"}
    assert grants["SCHEMA workspace.gold"] == {"USE SCHEMA", "SELECT"}
    assert grants["CATALOG workspace"] == {"USE CATALOG"}


def test_analysts_reach_gold_only():
    grants = {obj: p for p, obj, g, _ in grant_statements() if g == "analysts"}
    assert grants == {
        "CATALOG workspace": {"USE CATALOG"},
        "SCHEMA workspace.gold": {"USE SCHEMA", "SELECT"},
    }


def test_grants_file_is_not_run_by_a_notebook():
    """Notebooks may mention it in prose, but no code line refers to it."""
    for notebook in (GRANTS.parent.parent / "notebooks").glob("*.py"):
        code = [
            line
            for line in notebook.read_text().splitlines()
            if not line.lstrip().startswith("#")
        ]
        assert not any("grants" in line for line in code), notebook.name
