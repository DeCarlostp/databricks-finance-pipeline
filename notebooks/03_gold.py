# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
# MAGIC %md
# MAGIC # 03 Gold
# MAGIC Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance.
# MAGIC This replaces the gold tables. On Free Edition they keep their comments
# MAGIC and tags; 04_governance checks them after this and puts back anything
# MAGIC another workspace drops.
# MAGIC
# MAGIC Rebuilds the four gold reporting tables from `silver.contracts`. Every
# MAGIC table is replaced on each run; silver is only read. Gold has no supplier
# MAGIC names, because some suppliers are sole traders.
# MAGIC
# MAGIC Serverless environment: version 4, pinned in the header of this file.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

from finpipe.gold import TABLES, build_gold, read_gold, reconcile, write_gold  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
silver = f"{catalog}.silver"
gold = f"{catalog}.gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold}")

# COMMAND ----------

contracts = spark.table(f"{silver}.contracts")
write_gold(build_gold(contracts), gold)

# COMMAND ----------

# Check: per department, the contracts and net value in each gold table, as
# written, must equal silver.contracts. Stops the run if any line differs.
checks = reconcile(contracts, read_gold(spark, gold))
checks.show(truncate=False)

if not checks.where(~F.col("matches")).isEmpty():
    raise RuntimeError("Gold does not reconcile to silver.contracts; see above")

# COMMAND ----------

for table in TABLES:
    print(f"{gold}.{table}")
    display(spark.table(f"{gold}.{table}"))
