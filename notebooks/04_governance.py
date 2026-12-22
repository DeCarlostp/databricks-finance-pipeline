# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
# MAGIC %md
# MAGIC # 04 Governance
# MAGIC Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance.
# MAGIC Run this after every rebuild. On Free Edition, replacing the tables in 02
# MAGIC and 03 keeps comments, tags and the ABN mask, so this finds nothing to do.
# MAGIC It stays as a safety net for workspaces where a rebuild drops them.
# MAGIC
# MAGIC Writes Unity Catalog comments on every bronze, silver and gold table and
# MAGIC on every gold column, sets the layer, source, licence and
# MAGIC contains_sole_traders tags, and puts a column mask on
# MAGIC `silver.contracts.supplier_abn` so only the `engineers` group sees ABNs.
# MAGIC The text and the mask live in `src/finpipe/governance.py`.
# MAGIC
# MAGIC Only what differs from the catalog is changed, so a second run changes
# MAGIC nothing. If Free Edition refuses the mask, the error is printed and the
# MAGIC notebook carries on; comments and tags must succeed.
# MAGIC
# MAGIC Grants are in `sql/grants.sql` and are not run here.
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
queries = governance.current_queries(catalog)


def rows(name):
    return [tuple(row) for row in spark.sql(queries[name]).collect()]


def read_current():
    """The catalog's state. masks_known is False if the mask views can't be read;
    then the mask statements run every time."""
    try:
        masks, functions, masks_known = rows("masks"), rows("functions"), True
    except Exception as error:
        print(f"Can't read the column mask state: {type(error).__name__}: {error}")
        masks, functions, masks_known = [], [], False
    current = governance.current_from_rows(
        rows("tables"), rows("columns"), rows("tags"), masks, functions
    )
    return current, masks_known


# COMMAND ----------

current, masks_known = read_current()
missing = governance.missing_tables(current) + governance.missing_columns(current)
if missing:
    raise RuntimeError(
        "Run 01_bronze, 02_silver and 03_gold first. Not in the catalog: "
        + ", ".join(missing)
    )

statements = governance.plan(catalog, current)
mask_statements = governance.mask_plan(catalog, current)
print(
    f"{len(statements) + len(mask_statements)} statement(s) to run "
    f"({len(statements)} comments and tags, {len(mask_statements)} ABN mask)"
)
for statement in statements:
    print(statement)
    spark.sql(statement)

# COMMAND ----------

# The ABN mask. Free Edition may refuse it (one user, maybe no engineers
# group); then the error is printed and the run carries on.
mask_error = None
try:
    for statement in mask_statements:
        print(statement)
        spark.sql(statement)
except Exception as error:
    mask_error = f"{type(error).__name__}: {error}"
    print(f"Column mask refused: {mask_error}")

# COMMAND ----------

# Check: read the catalog again. Nothing should be left to change.
after, masks_known = read_current()
left = governance.plan(catalog, after)
if left:
    raise RuntimeError("The catalog still differs after the run:\n" + "\n".join(left))
print("Comments and tags match src/finpipe/governance.py")

if mask_error:
    print("ABN mask: NOT on silver.contracts.supplier_abn (refused, see above)")
elif not masks_known:
    print("ABN mask: statements ran, but the catalog's mask state can't be read")
elif governance.mask_plan(catalog, after):
    raise RuntimeError("The ABN mask statements ran but the mask is not in place")
else:
    print("ABN mask: on silver.contracts.supplier_abn")

# COMMAND ----------

# What this user sees in supplier_abn. Counts only, never the ABNs themselves.
# The workspace's only user is not in engineers, so with the mask on they see
# [masked] too. To remove the mask:
#   ALTER TABLE workspace.silver.contracts ALTER COLUMN supplier_abn DROP MASK
spark.sql(
    f"SELECT count_if(supplier_abn = '{governance.MASKED}') AS masked, "
    f"count_if(supplier_abn IS NULL) AS not_published, "
    f"count_if(supplier_abn <> '{governance.MASKED}') AS visible "
    f"FROM {catalog}.silver.contracts"
).show(truncate=False)
