# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
# MAGIC %md
# MAGIC # 01 Bronze
# MAGIC Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance.
# MAGIC **01_bronze** loads new files; then run 02, 03 and 04.
# MAGIC
# MAGIC Appends each new CSV in the `bronze.landing` volume to the bronze table
# MAGIC for its department layout. Files already loaded are skipped, so it is safe
# MAGIC to run again.
# MAGIC
# MAGIC Serverless environment: version 4, pinned in the header of this file.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from finpipe.bronze import load_file  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
schema = f"{catalog}.bronze"
landing = f"/Volumes/{catalog}/bronze/landing"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.landing")

# COMMAND ----------

files = sorted(f for f in os.listdir(landing) if f.lower().endswith(".csv"))
if not files:
    raise FileNotFoundError(f"No CSV files in {landing}. Upload them first.")

# One bad file should not stop the others, but the run must still fail.
failures = []
for name in files:
    try:
        result = load_file(spark, f"{landing}/{name}", schema)
        print(f"{'loaded ' if result.loaded else 'skipped'} {name} -> {result.table}")
    except Exception as error:
        failures.append(name)
        print(f"FAILED  {name}: {error}")

if failures:
    raise RuntimeError(f"{len(failures)} file(s) failed: {', '.join(failures)}")

# COMMAND ----------

# Rows per file, to compare with scripts/profile_raw.py.
for table in spark.catalog.listTables(schema):
    if table.name.startswith("contracts_"):
        print(table.name)
        spark.table(f"{schema}.{table.name}").groupBy("_source_file").count().show(
            truncate=False
        )
