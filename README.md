# WikiPulse — Real-Time Wikipedia Edit Analytics

> A production-structured real-time streaming pipeline that ingests live
> Wikipedia edits, processes them through a Delta Lake medallion architecture,
> and serves an auto-refreshing analytics dashboard.

---

## Architecture

```mermaid
flowchart LR
    A[Wikimedia SSE\nstream.wikimedia.org] -->|SSE events| B[Python Producer\nsseclient-py]
    B -->|JSON messages| C[Apache Kafka\nDocker or Upstash]
    C -->|Kafka stream| D[Spark Structured\nStreaming]
    D -->|raw append| E[(Bronze\nDelta Lake)]
    E -->|clean + type| F[(Silver\nDelta Lake)]
    F -->|1-min window| G[(Gold\nedits_per_min)]
    F -->|5-min window| H[(Gold\ntop_pages)]
    G --> I[Streamlit\nDashboard]
    H --> I
    G --> J[Databricks CE\nNotebook]
    H --> J
```

---

## Data flow — medallion architecture

```mermaid
flowchart TD
    subgraph Bronze ["Bronze — raw, append-only"]
        B1[All raw SSE fields]
        B2[_ingest_ts, _kafka_offset]
    end
    subgraph Silver ["Silver — cleaned, typed, deduplicated"]
        S1[Typed schema]
        S2[bytes_delta derived]
        S3[language parsed]
        S4[Null rows dropped]
        S5[Dedup on event_id]
    end
    subgraph Gold ["Gold — aggregated, query-ready"]
        G1[edits_per_minute\n1-min tumbling window]
        G2[top_pages\n5-min tumbling window]
    end
    Bronze --> Silver --> Gold
```

---

## Pipeline sequence

```mermaid
sequenceDiagram
    participant W as Wikimedia SSE
    participant P as Producer
    participant K as Kafka
    participant S as Spark
    participant D as Delta Lake
    participant UI as Dashboard
    W->>P: SSE event (JSON)
    P->>K: publish to wiki.edits
    K->>S: poll micro-batch (10s)
    S->>D: write Bronze (raw)
    S->>D: write Silver (clean)
    S->>D: write Gold (aggregate)
    UI->>D: query via DuckDB (every 5s)
    UI-->>UI: re-render metrics
```

---

## Tech stack

| Layer | Technology | Cost |
|---|---|---|
| Event source | Wikimedia SSE (real Wikipedia edits) | Free forever |
| Message broker | Apache Kafka (Docker or Upstash free tier) | Free |
| Stream processor | Apache Spark Structured Streaming (PySpark 4.x) | Free OSS |
| Storage format | Delta Lake OSS (ACID, time travel) | Free OSS |
| Query engine | DuckDB (serves dashboard from Parquet files) | Free |
| Dashboard | Streamlit (auto-refresh, Plotly charts) | Free |
| Cloud analytics | Databricks Community Edition | Free |

---

## Project structure

```
wikipulse-streaming/
├── producer/          Wikimedia SSE → Kafka publisher
├── processor/         Spark Structured Streaming orchestrator
├── transforms/        Bronze, Silver, Gold transform functions
├── app/               Streamlit real-time dashboard
├── notebooks/         Databricks CE analytics notebook
├── tests/             Unit tests (pytest)
└── docker/            Local Kafka via Docker Compose
```

---

## Setup guide

### Prerequisites

- Python 3.10+ (tested on Python 3.14)
- Java 17+ (required for PySpark 4.x) — `winget install Microsoft.OpenJDK.21`
- Docker Desktop (for local Kafka)
- Git

### Step 1 — Clone and install

```bash
git clone https://github.com/narendar-mandala/wikipulse-streaming.git
cd wikipulse-streaming
python -m pip install -r requirements.txt
```

### Step 2 — Configure environment

```bash
cp .env.example .env
# Edit .env with your Kafka credentials (or leave defaults for Docker)
```

### Step 3 — Start Kafka (Docker)

```bash
cd docker
docker-compose up -d
cd ..
```

### Step 4 — Start the producer (Terminal 1)

```bash
python -m producer.producer
# Logs edit count every 100 messages. Expect ~50–300 edits/min.
```

### Step 5 — Start the stream processor (Terminal 2)

```bash
python -m processor.stream_processor
# Spark starts, reads from Kafka, writes Bronze → Silver → Gold to ./delta/
# First Gold data appears after ~2 minutes.
```

### Step 6 — Launch the dashboard (Terminal 3)

```bash
streamlit run app/dashboard.py
# Opens http://localhost:8501 — auto-refreshes every 5 seconds
```

### Step 7 — Databricks analytics (optional)

Upload `notebooks/databricks_analysis.py` to your Databricks CE workspace:

1. Log into [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Go to **Workspace → Import** → select the `.py` file
3. Attach to a cluster and run all cells
4. Or use your workspace at: `https://dbc-67b2619d-a17e.cloud.databricks.com/#workspace/WikiPulse/analysis`

---

## Running tests

```bash
python -m pytest tests/ -v
```

Expected output:
```
tests/test_producer.py::TestProducerConfig::test_plaintext_producer_has_no_sasl  PASSED
tests/test_producer.py::TestProducerConfig::test_ssl_producer_has_sasl_fields    PASSED
tests/test_producer.py::TestProducerConfig::test_bootstrap_servers_is_list       PASSED
tests/test_producer.py::TestProducerConfig::test_acks_all_and_retries            PASSED
tests/test_producer.py::TestProducerConfig::test_value_serializer_encodes_json   PASSED
tests/test_transforms.py::TestBytesDetla::test_positive_delta                    PASSED
tests/test_transforms.py::TestBytesDetla::test_negative_delta                    PASSED
tests/test_transforms.py::TestBytesDetla::test_small_positive_delta              PASSED
tests/test_transforms.py::TestNullTitleFilter::test_empty_title_dropped          PASSED
tests/test_transforms.py::TestNullTitleFilter::test_null_title_dropped           PASSED
tests/test_transforms.py::TestNullTitleFilter::test_valid_rows_kept              PASSED
tests/test_transforms.py::TestNullTitleFilter::test_row_count_after_filter       PASSED
tests/test_transforms.py::TestLanguageParsing::test_english_wiki                 PASSED
tests/test_transforms.py::TestLanguageParsing::test_german_wiki                  PASSED
tests/test_transforms.py::TestLanguageParsing::test_spanish_wiki                 PASSED
```

---

## Key metrics tracked

- **Edit velocity** — edits per minute (rolling 1-min window)
- **Bot ratio** — percentage of edits made by bots vs humans
- **Top pages** — most-edited Wikipedia articles per 5-min window
- **Language activity** — edit volume by Wikipedia language edition
- **Bytes delta** — net change in article size per edit

---

## Delta Lake time travel

```python
# Read Silver table as of version 0 (first write)
spark.read.format("delta").option("versionAsOf", 0).load("./delta/silver")

# Read Bronze as of a specific timestamp
spark.read.format("delta") \
    .option("timestampAsOf", "2024-01-01 00:00:00") \
    .load("./delta/bronze")
```

---

## Switching Kafka from Docker to Upstash

Update `.env`:
```
KAFKA_BOOTSTRAP_SERVERS=your-cluster.upstash.io:9092
KAFKA_USERNAME=your-upstash-username
KAFKA_PASSWORD=your-upstash-password
KAFKA_USE_SSL=true
```

The producer and stream processor automatically switch to `SASL_SSL` when `KAFKA_USE_SSL=true`.

---

## License

MIT
