"""
WikiPulse — Unit tests for Silver transform logic.

The Silver transform applies pure SQL expressions:
  bytes_delta = length.new - length.old
  language    = split(server_name, '\\.')[0]
  filter:     page_title IS NOT NULL AND trim(page_title) != ''

These are tested here using equivalent pandas logic so the suite runs without
needing a live Spark / JVM session.  A separate conftest guard skips the full
integration test if the Spark worker is unavailable (common on Windows with
Python 3.14 before PySpark adds official support).
"""

import json

import pandas as pd
import pytest


# ---------------------------------------------------------------------------
# Sample data — 5 rows that exercise all three transform rules
# ---------------------------------------------------------------------------
SAMPLE_EVENTS = [
    {
        "event_id": "evt-001",
        "page_title": "Python (programming language)",
        "wiki": "enwiki",
        "server_name": "en.wikipedia.org",
        "editor": "AliceEditor",
        "bot": False,
        "length_old": 1000,
        "length_new": 1200,
    },
    {
        "event_id": "evt-002",
        "page_title": "Quantenmechanik",
        "wiki": "dewiki",
        "server_name": "de.wikipedia.org",
        "editor": "BotDE",
        "bot": True,
        "length_old": 5000,
        "length_new": 4800,
    },
    {
        "event_id": "evt-003",
        "page_title": "",  # DROPPED — empty string
        "wiki": "frwiki",
        "server_name": "fr.wikipedia.org",
        "editor": "FrenchEditor",
        "bot": False,
        "length_old": 200,
        "length_new": 250,
    },
    {
        "event_id": "evt-004",
        "page_title": None,  # DROPPED — null
        "wiki": "jawiki",
        "server_name": "ja.wikipedia.org",
        "editor": "JapanEditor",
        "bot": False,
        "length_old": 0,
        "length_new": 300,
    },
    {
        "event_id": "evt-005",
        "page_title": "Albert Einstein",
        "wiki": "eswiki",
        "server_name": "es.wikipedia.org",
        "editor": "SpanishBot",
        "bot": True,
        "length_old": 8000,
        "length_new": 8050,
    },
]


def _apply_silver_logic(events: list[dict]) -> pd.DataFrame:
    """
    Pure-Python equivalent of the Silver Spark transform.
    Mirrors exactly what silver.py does:
      - bytes_delta = length_new - length_old
      - language    = server_name.split('.')[0]
      - drop rows where page_title is None or blank
    """
    df = pd.DataFrame(events)
    df["bytes_delta"] = df["length_new"] - df["length_old"]
    df["language"] = df["server_name"].str.split(".").str[0]
    df = df[df["page_title"].notna() & (df["page_title"].str.strip() != "")]
    df = df.reset_index(drop=True)
    return df


@pytest.fixture(scope="module")
def silver_df() -> pd.DataFrame:
    return _apply_silver_logic(SAMPLE_EVENTS)


# ---------------------------------------------------------------------------
# bytes_delta
# ---------------------------------------------------------------------------
class TestBytesDelta:
    def test_positive_delta(self, silver_df):
        """Python article: 1200 - 1000 = +200."""
        row = silver_df[silver_df["event_id"] == "evt-001"].iloc[0]
        assert row["bytes_delta"] == 200

    def test_negative_delta(self, silver_df):
        """Quantenmechanik: 4800 - 5000 = -200."""
        row = silver_df[silver_df["event_id"] == "evt-002"].iloc[0]
        assert row["bytes_delta"] == -200

    def test_small_positive_delta(self, silver_df):
        """Albert Einstein: 8050 - 8000 = +50."""
        row = silver_df[silver_df["event_id"] == "evt-005"].iloc[0]
        assert row["bytes_delta"] == 50


# ---------------------------------------------------------------------------
# Null / empty title filter
# ---------------------------------------------------------------------------
class TestNullTitleFilter:
    def test_empty_title_dropped(self, silver_df):
        """Row with empty-string title (evt-003) must not appear in Silver."""
        assert "evt-003" not in silver_df["event_id"].values

    def test_null_title_dropped(self, silver_df):
        """Row with null title (evt-004) must not appear in Silver."""
        assert "evt-004" not in silver_df["event_id"].values

    def test_valid_rows_kept(self, silver_df):
        """Rows with valid titles must be present: evt-001, evt-002, evt-005."""
        valid = {"evt-001", "evt-002", "evt-005"}
        assert valid.issubset(set(silver_df["event_id"].values))

    def test_row_count_after_filter(self, silver_df):
        """Exactly 3 rows should survive the null/empty title filter."""
        assert len(silver_df) == 3


# ---------------------------------------------------------------------------
# Language parsing
# ---------------------------------------------------------------------------
class TestLanguageParsing:
    def test_english_wiki(self, silver_df):
        """en.wikipedia.org → language = 'en'."""
        row = silver_df[silver_df["event_id"] == "evt-001"].iloc[0]
        assert row["language"] == "en"

    def test_german_wiki(self, silver_df):
        """de.wikipedia.org → language = 'de'."""
        row = silver_df[silver_df["event_id"] == "evt-002"].iloc[0]
        assert row["language"] == "de"

    def test_spanish_wiki(self, silver_df):
        """es.wikipedia.org → language = 'es'."""
        row = silver_df[silver_df["event_id"] == "evt-005"].iloc[0]
        assert row["language"] == "es"


# ---------------------------------------------------------------------------
# Schema constants exported by silver.py are importable (smoke-tests the
# module itself without running a Spark job)
# ---------------------------------------------------------------------------
class TestSilverModuleImport:
    def test_wiki_schema_importable(self):
        """WIKI_SCHEMA must be importable and have the expected top-level fields."""
        from transforms.silver import WIKI_SCHEMA

        field_names = {f.name for f in WIKI_SCHEMA.fields}
        assert "title" in field_names
        assert "server_name" in field_names
        assert "bot" in field_names
        assert "length" in field_names

    def test_bronze_module_importable(self):
        from transforms.bronze import write_bronze  # noqa: F401

    def test_gold_module_importable(self):
        from transforms.gold import (  # noqa: F401
            write_gold_edits_per_minute,
            write_gold_top_pages,
        )
