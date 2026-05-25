"""
WikiPulse — Bronze Transform
Writes raw Kafka bytes to Delta Lake Bronze table (append-only, no schema enforcement).
"""

import logging
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

logger = logging.getLogger("wikipulse.transforms.bronze")


def write_bronze(spark: SparkSession, kafka_df: DataFrame) -> StreamingQuery:
    """
    Parse raw Kafka value bytes as UTF-8 strings, attach ingestion metadata,
    and stream-write to the Bronze Delta table.

    Args:
        spark:    Active SparkSession with Delta extensions configured.
        kafka_df: Kafka source DataFrame (columns: key, value, topic,
                  partition, offset, timestamp, …).

    Returns:
        The active StreamingQuery object.
    """
    delta_base = os.getenv("DELTA_BASE_PATH", "./delta")
    bronze_path = f"{delta_base}/bronze"
    checkpoint_path = f"{delta_base}/_checkpoints/bronze"

    logger.info("Bronze writer target: %s", bronze_path)

    bronze_df = kafka_df.select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("offset").alias("_kafka_offset"),
        F.col("partition").alias("_kafka_partition"),
        F.col("timestamp").alias("_kafka_ts"),
        F.current_timestamp().alias("_ingest_ts"),
    )

    query: StreamingQuery = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="10 seconds")
        .start(bronze_path)
    )

    logger.info("Bronze streaming query started (queryId=%s).", query.id)
    return query
