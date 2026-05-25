"""
WikiPulse — Gold Transforms
Two aggregation jobs that read Silver and produce query-ready Gold tables.
"""

import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

logger = logging.getLogger("wikipulse.transforms.gold")


def write_gold_edits_per_minute(spark: SparkSession) -> StreamingQuery:
    """
    1-minute tumbling window aggregation over Silver events.
    Produces: window_start, window_end, total_edits, bot_edits,
              human_edits, bot_pct (0–100 double).

    Args:
        spark: Active SparkSession with Delta extensions configured.

    Returns:
        The active StreamingQuery object.
    """
    delta_base = os.getenv("DELTA_BASE_PATH", "./delta")
    silver_path = f"{delta_base}/silver"
    gold_path = f"{delta_base}/gold/edits_per_minute"
    checkpoint_path = f"{delta_base}/_checkpoints/gold_edits_per_minute"

    logger.info("Gold[edits_per_minute] writer target: %s", gold_path)

    silver_stream = (
        spark.readStream.format("delta")
        .load(silver_path)
        .withWatermark("event_ts", "2 minutes")
    )

    agg_df = (
        silver_stream.groupBy(F.window(F.col("event_ts"), "1 minute"))
        .agg(
            F.count("*").alias("total_edits"),
            F.sum(F.when(F.col("bot") == True, 1).otherwise(0)).alias("bot_edits"),
            F.sum(F.when(F.col("bot") == False, 1).otherwise(0)).alias("human_edits"),
        )
        .withColumn(
            "bot_pct",
            F.round(
                (
                    F.col("bot_edits").cast("double")
                    / F.col("total_edits").cast("double")
                )
                * 100.0,
                2,
            ),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "total_edits",
            "bot_edits",
            "human_edits",
            "bot_pct",
        )
    )

    query: StreamingQuery = (
        agg_df.writeStream.format("delta")
        .outputMode("complete")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="30 seconds")
        .start(gold_path)
    )

    logger.info(
        "Gold[edits_per_minute] streaming query started (queryId=%s).", query.id
    )
    return query


def write_gold_top_pages(spark: SparkSession) -> StreamingQuery:
    """
    5-minute tumbling window aggregation over Silver events.
    Produces: window_start, window_end, wiki, page_title,
              edit_count, total_bytes_delta.

    Args:
        spark: Active SparkSession with Delta extensions configured.

    Returns:
        The active StreamingQuery object.
    """
    delta_base = os.getenv("DELTA_BASE_PATH", "./delta")
    silver_path = f"{delta_base}/silver"
    gold_path = f"{delta_base}/gold/top_pages"
    checkpoint_path = f"{delta_base}/_checkpoints/gold_top_pages"

    logger.info("Gold[top_pages] writer target: %s", gold_path)

    silver_stream = (
        spark.readStream.format("delta")
        .load(silver_path)
        .withWatermark("event_ts", "10 minutes")
    )

    agg_df = (
        silver_stream.groupBy(
            F.window(F.col("event_ts"), "5 minutes"),
            F.col("wiki"),
            F.col("page_title"),
        )
        .agg(
            F.count("*").alias("edit_count"),
            F.sum("bytes_delta").alias("total_bytes_delta"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "wiki",
            "page_title",
            "edit_count",
            "total_bytes_delta",
        )
    )

    query: StreamingQuery = (
        agg_df.writeStream.format("delta")
        .outputMode("complete")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="60 seconds")
        .start(gold_path)
    )

    logger.info("Gold[top_pages] streaming query started (queryId=%s).", query.id)
    return query
