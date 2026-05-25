"""
WikiPulse — Spark Structured Streaming Orchestrator
Reads from Kafka, writes Bronze → Silver → Gold via Delta Lake.
"""

import logging
import os
import signal
import sys

from dotenv import load_dotenv
from pyspark.sql import SparkSession

from transforms.bronze import write_bronze
from transforms.gold import write_gold_edits_per_minute, write_gold_top_pages
from transforms.silver import write_silver

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("wikipulse.processor")

# Collected streaming queries for graceful shutdown
_active_queries = []


def _handle_signal(signum, frame):
    logger.info(
        "Shutdown signal received (%s) — stopping all streaming queries.", signum
    )
    for q in _active_queries:
        try:
            q.stop()
        except Exception as exc:
            logger.warning("Error stopping query %s: %s", q.id, exc)
    sys.exit(0)


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def _build_spark() -> SparkSession:
    """Create and return a Delta-enabled SparkSession."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    use_ssl = os.getenv("KAFKA_USE_SSL", "false").lower() == "true"

    # On Windows, Docker Desktop injects "host.docker.internal" into the hosts
    # file and Spark can pick it up as the driver hostname, breaking the Python
    # worker connection.  Force localhost binding explicitly.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    # PySpark 4.1.x uses Scala 2.13 artifacts
    spark = (
        SparkSession.builder.appName("WikiPulse")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.13:4.1.0,"
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2",
        )
        # Reduce verbosity of Spark internal logs
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "SparkSession created (version=%s, appName=%s).",
        spark.version,
        spark.sparkContext.appName,
    )
    return spark


def _build_kafka_read_options() -> dict:
    """Return Kafka read options dict, SSL or plaintext depending on .env."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "wiki.edits")
    use_ssl = os.getenv("KAFKA_USE_SSL", "false").lower() == "true"

    opts = {
        "kafka.bootstrap.servers": bootstrap,
        "subscribe": topic,
        "startingOffsets": "latest",
        "failOnDataLoss": "false",
    }

    if use_ssl:
        username = os.getenv("KAFKA_USERNAME", "")
        password = os.getenv("KAFKA_PASSWORD", "")
        jaas = (
            f"org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{username}" password="{password}";'
        )
        opts["kafka.security.protocol"] = "SASL_SSL"
        opts["kafka.sasl.mechanism"] = "PLAIN"
        opts["kafka.sasl.jaas.config"] = jaas

    return opts


def run_processor() -> None:
    """Main entry point — build Spark, wire up Kafka → Bronze → Silver → Gold."""
    spark = _build_spark()
    kafka_opts = _build_kafka_read_options()

    logger.info("Reading from Kafka topic '%s'.", kafka_opts.get("subscribe"))

    kafka_df = spark.readStream.format("kafka").options(**kafka_opts).load()

    # Bronze — raw append
    q_bronze = write_bronze(spark, kafka_df)
    _active_queries.append(q_bronze)

    # Silver — clean + type (reads Bronze Delta)
    q_silver = write_silver(spark)
    _active_queries.append(q_silver)

    # Gold — 1-min window aggregation
    q_gold_epm = write_gold_edits_per_minute(spark)
    _active_queries.append(q_gold_epm)

    # Gold — 5-min top pages aggregation
    q_gold_top = write_gold_top_pages(spark)
    _active_queries.append(q_gold_top)

    logger.info(
        "All %d streaming queries running. Awaiting termination …",
        len(_active_queries),
    )

    # Block until any query fails or is stopped
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run_processor()
