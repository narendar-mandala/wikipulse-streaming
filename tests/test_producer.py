"""
WikiPulse — Unit tests for producer config builder.
Tests that correct Kafka security settings are returned for SSL vs plaintext.
"""

import os
from unittest.mock import MagicMock, patch

import pytest


class TestProducerConfig:
    """Tests that _build_producer constructs the right KafkaProducer kwargs."""

    def _get_producer_kwargs(self, call_args):
        """Extract kwargs from a mock KafkaProducer call."""
        # call_args.kwargs for keyword-only calls
        if call_args.kwargs:
            return call_args.kwargs
        # Fall back to positional args dict
        return {}

    @patch("producer.producer.KafkaProducer")
    def test_plaintext_producer_has_no_sasl(self, mock_kafka, monkeypatch):
        """When KAFKA_USE_SSL=false, security_protocol must be PLAINTEXT with no SASL fields."""
        monkeypatch.setenv("KAFKA_USE_SSL", "false")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("KAFKA_USERNAME", "")
        monkeypatch.setenv("KAFKA_PASSWORD", "")

        mock_instance = MagicMock()
        mock_kafka.return_value = mock_instance

        from producer.producer import _build_producer

        _build_producer()

        assert mock_kafka.called, "KafkaProducer should be instantiated"
        call_kwargs = mock_kafka.call_args[1]

        assert call_kwargs.get("security_protocol") == "PLAINTEXT"
        assert "sasl_mechanism" not in call_kwargs
        assert "sasl_plain_username" not in call_kwargs
        assert "sasl_plain_password" not in call_kwargs

    @patch("producer.producer.KafkaProducer")
    def test_ssl_producer_has_sasl_fields(self, mock_kafka, monkeypatch):
        """When KAFKA_USE_SSL=true, security_protocol must be SASL_SSL with PLAIN mechanism."""
        monkeypatch.setenv("KAFKA_USE_SSL", "true")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "test-host:9092")
        monkeypatch.setenv("KAFKA_USERNAME", "testuser")
        monkeypatch.setenv("KAFKA_PASSWORD", "testpass")

        mock_instance = MagicMock()
        mock_kafka.return_value = mock_instance

        from producer.producer import _build_producer

        _build_producer()

        assert mock_kafka.called, "KafkaProducer should be instantiated"
        call_kwargs = mock_kafka.call_args[1]

        assert call_kwargs.get("security_protocol") == "SASL_SSL"
        assert call_kwargs.get("sasl_mechanism") == "PLAIN"
        assert call_kwargs.get("sasl_plain_username") == "testuser"
        assert call_kwargs.get("sasl_plain_password") == "testpass"

    @patch("producer.producer.KafkaProducer")
    def test_bootstrap_servers_is_list(self, mock_kafka, monkeypatch):
        """bootstrap_servers must always be a list, not a raw string."""
        monkeypatch.setenv("KAFKA_USE_SSL", "false")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        mock_kafka.return_value = MagicMock()

        from producer.producer import _build_producer

        _build_producer()

        call_kwargs = mock_kafka.call_args[1]
        assert isinstance(call_kwargs.get("bootstrap_servers"), list)

    @patch("producer.producer.KafkaProducer")
    def test_acks_all_and_retries(self, mock_kafka, monkeypatch):
        """Producer must use acks='all' and retries=5 for durability."""
        monkeypatch.setenv("KAFKA_USE_SSL", "false")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        mock_kafka.return_value = MagicMock()

        from producer.producer import _build_producer

        _build_producer()

        call_kwargs = mock_kafka.call_args[1]
        assert call_kwargs.get("acks") == "all"
        assert call_kwargs.get("retries") == 5

    @patch("producer.producer.KafkaProducer")
    def test_value_serializer_encodes_json(self, mock_kafka, monkeypatch):
        """value_serializer must JSON-encode and UTF-8 encode the payload."""
        monkeypatch.setenv("KAFKA_USE_SSL", "false")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        mock_kafka.return_value = MagicMock()

        from producer.producer import _build_producer

        _build_producer()

        call_kwargs = mock_kafka.call_args[1]
        serializer = call_kwargs.get("value_serializer")
        assert serializer is not None
        result = serializer({"key": "value"})
        assert isinstance(result, bytes)
        import json

        assert json.loads(result) == {"key": "value"}
