# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
# MAGIC %md
# MAGIC # 04 Governance
# MAGIC Writes Unity Catalog comments on every bronze, silver and gold table and
# MAGIC on every gold column, and sets the layer, source, licence and
# MAGIC contains_sole_traders tags. The text lives in `src/finpipe/governance.py`.
# MAGIC
# MAGIC Only what differs from the catalog is changed, so a second run changes
# MAGIC nothing. Run it after 03_gold: a rebuild may clear comments, and this
# MAGIC puts them back.
# MAGIC
# MAGIC Grants are in `sql/grants.sql` and are not run here. The last cell tries
# MAGIC a column mask on `silver.contracts.supplier_abn` and carries on if Free
# MAGIC Edition refuses it.
# MAGIC
# MAGIC Serverless environment: version 4, pinned in the header of this file.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from finpipe import governance  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")


def read_current():
    queries = governance.current_queries(catalog)
    return governance.current_from_rows(
        *(
            [tuple(row) for row in spark.sql(queries[name]).collect()]
            for name in ("tables", "columns", "tags")
        )
    )


# COMMAND ----------

current = read_current()
missing = governance.missing_tables(current) + governance.missing_columns(current)
if missing:
    raise RuntimeError(
        "Run notebooks 01 to 03 first. Not in the catalog: " + ", ".join(missing)
    )

statements = governance.plan(catalog, current)
print(f"{len(statements)} statement(s) to run")
for statement in statements:
    print(statement)
    spark.sql(statement)

# COMMAND ----------

# Check: read the catalog again. Nothing should be left to change.
left = governance.plan(catalog, read_current())
if left:
    raise RuntimeError("The catalog still differs after the run:\n" + "\n".join(left))
print("Comments and tags match src/finpipe/governance.py")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column mask on supplier_abn (a try)
# MAGIC Hides `silver.contracts.supplier_abn` from anyone not in the `engineers`
# MAGIC group. Free Edition has one user and may have no such group, or may
# MAGIC refuse masks; then the error is printed and the notebook carries on.
# MAGIC The outcome is recorded in docs/DECISIONS.md. While the mask is on, the
# MAGIC workspace's only user is not in `engineers`, so they see `[masked]`.
# MAGIC To remove it:
# MAGIC `ALTER TABLE workspace.silver.contracts ALTER COLUMN supplier_abn DROP MASK`

# COMMAND ----------

try:
    for statement in governance.abn_mask_sql(catalog):
        print(statement)
        spark.sql(statement)
    # Counts only, never the ABNs themselves.
    print("Mask applied. supplier_abn as this user sees it:")
    spark.sql(
        f"SELECT count_if(supplier_abn = '{governance.MASKED}') AS masked, "
        f"count_if(supplier_abn IS NULL) AS not_published, "
        f"count_if(supplier_abn <> '{governance.MASKED}') AS visible "
        f"FROM {catalog}.silver.contracts"
    ).show(truncate=False)
except Exception as error:
    print(f"Column mask refused: {type(error).__name__}: {error}")
