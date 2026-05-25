"""
WikiPulse — Kafka Producer
Consumes the Wikimedia SSE real-time edit stream and publishes each event
as a JSON message to the configured Kafka topic.
"""

import json
import logging
import os
import signal
import sys
import time
from typing import Optional

import sseclient
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("wikipulse.producer")

WIKIMEDIA_SSE_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
MAX_RETRIES = 5
BASE_BACKOFF_SECONDS = 1.0

_shutdown = False


def _handle_signal(signum, frame):
    global _shutdown
    logger.info("Shutdown signal received (%s) — stopping producer.", signum)
    _shutdown = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def _build_producer() -> KafkaProducer:
    """Build a KafkaProducer using settings from .env."""
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    use_ssl = os.getenv("KAFKA_USE_SSL", "false").lower() == "true"

    common_kwargs = dict(
        bootstrap_servers=[bootstrap],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=5,
        acks="all",
    )

    if use_ssl:
        logger.info("Connecting to Kafka via SASL_SSL (Upstash).")
        producer = KafkaProducer(
            **common_kwargs,
            security_protocol="SASL_SSL",
            sasl_mechanism="PLAIN",
            sasl_plain_username=os.getenv("KAFKA_USERNAME"),
            sasl_plain_password=os.getenv("KAFKA_PASSWORD"),
        )
    else:
        logger.info("Connecting to Kafka via PLAINTEXT (local Docker).")
        producer = KafkaProducer(
            **common_kwargs,
            security_protocol="PLAINTEXT",
        )

    return producer


def _connect_sse(
    retries_left: int = MAX_RETRIES, backoff: float = BASE_BACKOFF_SECONDS
):
    """Open the Wikimedia SSE stream with exponential backoff reconnection."""
    attempt = 0
    while not _shutdown:
        try:
            logger.info("Connecting to Wikimedia SSE stream (attempt %d).", attempt + 1)
            response = requests.get(
                WIKIMEDIA_SSE_URL,
                stream=True,
                headers={"Accept": "text/event-stream"},
                timeout=30,
            )
            response.raise_for_status()
            return sseclient.SSEClient(response)
        except Exception as exc:
            attempt += 1
            if attempt > retries_left:
                logger.error(
                    "Max retries (%d) exceeded. Last error: %s", MAX_RETRIES, exc
                )
                raise
            wait = backoff * (2 ** (attempt - 1))
            logger.warning("SSE connection failed (%s). Retrying in %.1fs …", exc, wait)
            time.sleep(wait)
    return None


def run_producer() -> None:
    """Main producer loop — reads SSE events and publishes to Kafka."""
    topic = os.getenv("KAFKA_TOPIC", "wiki.edits")
    producer: Optional[KafkaProducer] = None

    try:
        producer = _build_producer()
        logger.info("Kafka producer ready. Publishing to topic '%s'.", topic)

        event_count = 0
        byte_count = 0
        last_throughput_ts = time.time()

        sse = _connect_sse()
        if sse is None:
            return

        for event in sse:
            if _shutdown:
                break

            if not event.data or event.data.strip() == "":
                continue

            try:
                payload = json.loads(event.data)
            except json.JSONDecodeError as exc:
                logger.error("JSON parse error: %s | raw: %.120s", exc, event.data)
                continue

            try:
                future = producer.send(topic, value=payload)
                future.add_errback(
                    lambda exc: logger.error("Kafka send error: %s", exc)
                )
            except KafkaError as exc:
                logger.error("Kafka publish error: %s", exc)
                continue

            raw_bytes = len(event.data.encode("utf-8"))
            event_count += 1
            byte_count += raw_bytes

            if event_count % 100 == 0:
                logger.info("Published %d events so far.", event_count)

            now = time.time()
            elapsed = now - last_throughput_ts
            if elapsed >= 60:
                bps = byte_count / elapsed
                logger.info(
                    "Throughput: %.1f bytes/sec over last %.0fs (%d events).",
                    bps,
                    elapsed,
                    event_count,
                )
                byte_count = 0
                last_throughput_ts = now

    except Exception as exc:
        logger.exception("Fatal producer error: %s", exc)
        sys.exit(1)
    finally:
        if producer is not None:
            logger.info("Flushing and closing Kafka producer …")
            producer.flush()
            producer.close()
        logger.info("Producer stopped. Total events published: %d", event_count)


if __name__ == "__main__":
    run_producer()
