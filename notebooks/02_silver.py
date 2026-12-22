# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "4"
# ///
# MAGIC %md
# MAGIC # 02 Silver
# MAGIC Run order: 01_bronze -> 02_silver -> 03_gold -> 04_governance.
# MAGIC This replaces `silver.contracts`. On Free Edition the table keeps its
# MAGIC comments, tags and ABN mask; 04_governance checks them after 03_gold
# MAGIC and puts back anything another workspace drops.
# MAGIC
# MAGIC Rebuilds `silver.contracts` and `silver.contracts_quarantine` from every
# MAGIC bronze table. Both tables are replaced on each run; bronze is only read.
# MAGIC
# MAGIC Serverless environment: version 4, pinned in the header of this file.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

from finpipe.silver import (  # noqa: E402
    build_silver,
    counts_by_department,
    write_silver,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
bronze = f"{catalog}.bronze"
silver = f"{catalog}.silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver}")

# COMMAND ----------

write_silver(build_silver(spark, bronze), silver)

# COMMAND ----------

# Rows per department. bronze must equal silver + quarantine on every line.
counts = counts_by_department(spark, bronze, silver)
counts.show(truncate=False)

mismatched = counts.where(F.col("bronze") != F.col("silver") + F.col("quarantine"))
if not mismatched.isEmpty():
    raise RuntimeError("Some bronze rows are missing from silver and quarantine")

# COMMAND ----------

# Why rows were quarantined, per department.
(
    spark.table(f"{silver}.contracts_quarantine")
    .groupBy("department", "rule")
    .count()
    .orderBy("department", F.desc("count"))
    .show(100, truncate=False)
)

# COMMAND ----------

# Warnings on rows kept in silver.
(
    spark.table(f"{silver}.contracts")
    .select("department", F.explode("quality_warnings").alias("warning"))
    .groupBy("department", "warning.rule")
    .count()
    .orderBy("department", "rule")
    .show(100, truncate=False)
)

# COMMAND ----------

# Rows kept in silver with a negative value, a $0 value, or a contract ID with
# more than one value or date.
(
    spark.table(f"{silver}.contracts")
    .groupBy("department")
    .agg(
        F.sum(F.col("is_variation_or_credit").cast("int")).alias("credits"),
        F.sum(F.col("is_variation").cast("int")).alias("variations"),
        F.sum(F.col("is_value_not_stated").cast("int")).alias("value_not_stated"),
    )
    .orderBy("department")
    .show(truncate=False)
)
