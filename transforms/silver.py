"""
WikiPulse — Silver Transform
Reads Bronze Delta stream → cleans, types, deduplicates → writes Silver Delta table.
"""

import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logger = logging.getLogger("wikipulse.transforms.silver")

# Schema for the JSON payload from Wikimedia SSE
WIKI_SCHEMA = StructType(
    [
        StructField("$schema", StringType(), True),
        StructField(
            "meta",
            StructType(
                [
                    StructField("id", StringType(), True),
                    StructField("dt", StringType(), True),
                    StructField("domain", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("type", StringType(), True),
        StructField("title", StringType(), True),
        StructField("wiki", StringType(), True),
        StructField("server_name", StringType(), True),
        StructField("user", StringType(), True),
        StructField("bot", BooleanType(), True),
        StructField(
            "length",
            StructType(
                [
                    StructField("old", IntegerType(), True),
                    StructField("new", IntegerType(), True),
                ]
            ),
            True,
        ),
        StructField("comment", StringType(), True),
    ]
)


def write_silver(spark: SparkSession) -> StreamingQuery:
    """
    Read Bronze Delta table as a stream, apply type casting, derive computed
    columns, deduplicate on event_id, and write to the Silver Delta table.

    Args:
        spark: Active SparkSession with Delta extensions configured.

    Returns:
        The active StreamingQuery object.
    """
    delta_base = os.getenv("DELTA_BASE_PATH", "./delta")
    bronze_path = f"{delta_base}/bronze"
    silver_path = f"{delta_base}/silver"
    checkpoint_path = f"{delta_base}/_checkpoints/silver"

    logger.info("Silver writer: %s → %s", bronze_path, silver_path)

    # Read Bronze as a stream
    bronze_stream = spark.readStream.format("delta").load(bronze_path)

    # Parse JSON payload using the explicit schema
    parsed = bronze_stream.withColumn(
        "payload", F.from_json(F.col("raw_json"), WIKI_SCHEMA)
    )

    # Flatten and derive columns
    silver_df = (
        parsed.select(
            F.col("payload.meta.id").alias("event_id"),
            F.col("payload.title").alias("page_title"),
            F.col("payload.wiki").alias("wiki"),
            F.col("payload.server_name").alias("server_name"),
            F.col("payload.user").alias("editor"),
            F.col("payload.bot").alias("bot"),
            F.col("payload.type").alias("event_type"),
            F.col("payload.comment").alias("comment"),
            F.to_timestamp(F.col("payload.meta.dt")).alias("event_ts"),
            (
                F.col("payload.length.new").cast(IntegerType())
                - F.col("payload.length.old").cast(IntegerType())
            ).alias("bytes_delta"),
            F.split(F.col("payload.server_name"), "\\.").getItem(0).alias("language"),
            F.col("_ingest_ts"),
            F.col("_kafka_offset"),
        )
        # Drop rows with null or empty page_title
        .filter(F.col("page_title").isNotNull() & (F.trim(F.col("page_title")) != ""))
        # Deduplicate on event_id within a 10-minute watermark
        .withWatermark("event_ts", "10 minutes").dropDuplicates(
            ["event_id", "event_ts"]
        )
    )

    query: StreamingQuery = (
        silver_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="15 seconds")
        .start(silver_path)
    )

    logger.info("Silver streaming query started (queryId=%s).", query.id)
    return query
