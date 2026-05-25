# Databricks notebook source
# MAGIC %md
# MAGIC # WikiPulse — Gold Layer Analytics
# MAGIC
# MAGIC This notebook reads the Gold Delta Lake tables produced by the WikiPulse
# MAGIC streaming pipeline and surfaces key metrics:
# MAGIC - Edit velocity over time
# MAGIC - Bot vs human ratio
# MAGIC - Top pages by edit volume
# MAGIC - Delta table metadata and time-travel demo

# COMMAND ----------

# In Databricks, Delta Lake and PySpark are pre-installed.
# matplotlib and pandas are also built-in. Nothing extra needed.
# (duckdb is only used in the local Streamlit dashboard, not here)

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# Configuration — update DELTA_BASE_PATH to your DBFS or Unity Catalog path
DELTA_BASE_PATH = "/dbfs/wikipulse/delta"

GOLD_EPM_PATH = f"{DELTA_BASE_PATH}/gold/edits_per_minute"
GOLD_TOP_PATH = f"{DELTA_BASE_PATH}/gold/top_pages"
SILVER_PATH = f"{DELTA_BASE_PATH}/silver"

print(f"Gold edits_per_minute : {GOLD_EPM_PATH}")
print(f"Gold top_pages        : {GOLD_TOP_PATH}")
print(f"Silver                : {SILVER_PATH}")

# COMMAND ----------

# Read Gold: edits_per_minute
gold_epm_df = spark.read.format("delta").load(GOLD_EPM_PATH)
gold_epm_df.createOrReplaceTempView("gold_edits_per_minute")
print(f"gold_edits_per_minute row count: {gold_epm_df.count():,}")
gold_epm_df.printSchema()

# COMMAND ----------

# SQL: edits per minute — last 2 hours
edits_last_2h = spark.sql("""
    SELECT
        window_start,
        window_end,
        total_edits,
        bot_edits,
        human_edits,
        ROUND(bot_pct, 2) AS bot_pct
    FROM gold_edits_per_minute
    WHERE window_start >= current_timestamp() - INTERVAL 2 HOURS
    ORDER BY window_start DESC
""")
edits_last_2h.createOrReplaceTempView("edits_last_2h")
display(edits_last_2h)

# COMMAND ----------

# Edit velocity chart — display via Databricks display()
display(
    spark.sql("""
        SELECT window_start, total_edits, bot_edits, human_edits
        FROM edits_last_2h
        ORDER BY window_start
    """)
)

# COMMAND ----------

# Read Gold: top_pages
gold_top_df = spark.read.format("delta").load(GOLD_TOP_PATH)
gold_top_df.createOrReplaceTempView("gold_top_pages")
print(f"gold_top_pages row count: {gold_top_df.count():,}")
gold_top_df.printSchema()

# COMMAND ----------

# SQL: top 20 pages by edit count in last 24 hours
top_pages_24h = spark.sql("""
    SELECT
        wiki,
        page_title,
        SUM(edit_count)          AS total_edits,
        SUM(total_bytes_delta)   AS net_bytes_delta
    FROM gold_top_pages
    WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS
    GROUP BY wiki, page_title
    ORDER BY total_edits DESC
    LIMIT 20
""")
display(top_pages_24h)

# COMMAND ----------

# Bot vs human ratio over time — bar chart
bot_ratio_df = spark.sql("""
    SELECT
        window_start,
        bot_edits,
        human_edits
    FROM edits_last_2h
    ORDER BY window_start
""")
display(bot_ratio_df)

# COMMAND ----------

# Delta table metadata — DESCRIBE DETAIL on both Gold tables
print("=== edits_per_minute ===")
spark.sql(f"DESCRIBE DETAIL delta.`{GOLD_EPM_PATH}`").show(truncate=False)

print("=== top_pages ===")
spark.sql(f"DESCRIBE DETAIL delta.`{GOLD_TOP_PATH}`").show(truncate=False)

# COMMAND ----------

# Delta time travel demo — read Silver table as of version 0
silver_v0 = (
    spark.read
    .format("delta")
    .option("versionAsOf", 0)
    .load(SILVER_PATH)
)
print(f"Silver v0 row count: {silver_v0.count():,}")
display(silver_v0.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Metric | Value |
# MAGIC |--------|-------|
# MAGIC | Pipeline | WikiPulse — Wikimedia SSE → Kafka → Spark → Delta Lake |
# MAGIC | Bronze | Raw append-only SSE events |
# MAGIC | Silver | Typed, deduplicated, `bytes_delta` + `language` derived |
# MAGIC | Gold: edits_per_minute | 1-min tumbling window — edit velocity + bot ratio |
# MAGIC | Gold: top_pages | 5-min tumbling window — most-edited articles per wiki |
# MAGIC
# MAGIC **Key findings template** (fill in after running)
# MAGIC - Average edits/min: ___
# MAGIC - Peak bot percentage: ___
# MAGIC - Most active Wikipedia language edition: ___
# MAGIC - Top edited page in last 24h: ___
