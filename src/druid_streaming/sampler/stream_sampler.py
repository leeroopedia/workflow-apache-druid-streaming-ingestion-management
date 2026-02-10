"""
Stream data sampler for validating connectivity and previewing data.

Uses the Druid sampler API (POST /druid/indexer/v1/sampler) to fetch
a snapshot of records from a Kafka topic or Kinesis stream before
creating a full supervisor.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from druid_streaming.client.druid_client import DruidClient
from druid_streaming.models.supervisor import (
    SampleResponse,
    SamplerConfig,
)

logger = logging.getLogger(__name__)

# Default input formats used during sampling
KAFKA_SAMPLE_INPUT_FORMAT: Dict[str, Any] = {"type": "json"}
KINESIS_SAMPLE_INPUT_FORMAT: Dict[str, Any] = {"type": "json"}

PLACEHOLDER_TIMESTAMP_SPEC: Dict[str, Any] = {
    "column": "__time",
    "format": "iso",
    "missingValue": "2010-01-01T00:00:00Z",
}


class StreamSampler:
    """Preview data from a Kafka or Kinesis stream via the Druid sampler API.

    Args:
        client: An initialized :class:`DruidClient` instance.
        sampler_config: Optional sampler configuration overrides.
    """

    def __init__(
        self,
        client: DruidClient,
        sampler_config: Optional[SamplerConfig] = None,
    ) -> None:
        self._client = client
        self._config = sampler_config or SamplerConfig()

    def sample_kafka(
        self,
        bootstrap_servers: str,
        topic: str,
        consumer_properties: Optional[Dict[str, str]] = None,
        input_format: Optional[Dict[str, Any]] = None,
        use_earliest_offset: bool = True,
    ) -> SampleResponse:
        """Sample data from a Kafka topic.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
            topic: The Kafka topic to sample from.
            consumer_properties: Additional Kafka consumer properties
                (e.g. security protocol, SASL settings).
            input_format: Data format specification (defaults to JSON).
            use_earliest_offset: If True, read from the earliest offset.

        Returns:
            Sampled rows from the topic.
        """
        props = dict(consumer_properties or {})
        props["bootstrap.servers"] = bootstrap_servers

        io_config: Dict[str, Any] = {
            "type": "kafka",
            "topic": topic,
            "consumerProperties": props,
            "useEarliestOffset": use_earliest_offset,
            "inputFormat": input_format or KAFKA_SAMPLE_INPUT_FORMAT,
        }

        return self._run_sample("kafka", io_config)

    def sample_kinesis(
        self,
        stream: str,
        region: str = "us-east-1",
        endpoint: Optional[str] = None,
        input_format: Optional[Dict[str, Any]] = None,
        use_earliest_sequence: bool = True,
    ) -> SampleResponse:
        """Sample data from a Kinesis stream.

        Args:
            stream: The Kinesis stream name.
            region: AWS region for the stream.
            endpoint: Optional custom Kinesis endpoint URL.
            input_format: Data format specification (defaults to JSON).
            use_earliest_sequence: If True, read from the earliest sequence number.

        Returns:
            Sampled rows from the stream.
        """
        io_config: Dict[str, Any] = {
            "type": "kinesis",
            "stream": stream,
            "endpoint": endpoint or f"kinesis.{region}.amazonaws.com",
            "useEarliestSequenceNumber": use_earliest_sequence,
            "inputFormat": input_format or KINESIS_SAMPLE_INPUT_FORMAT,
        }

        return self._run_sample("kinesis", io_config)

    def _run_sample(
        self,
        source_type: str,
        io_config: Dict[str, Any],
    ) -> SampleResponse:
        """Build and submit a sampler request.

        Args:
            source_type: ``"kafka"`` or ``"kinesis"``.
            io_config: The I/O configuration for the sampler.

        Returns:
            Parsed :class:`SampleResponse`.
        """
        sample_spec: Dict[str, Any] = {
            "type": source_type,
            "spec": {
                "type": source_type,
                "ioConfig": io_config,
                "dataSchema": {
                    "dataSource": "sample",
                    "timestampSpec": PLACEHOLDER_TIMESTAMP_SPEC,
                    "dimensionsSpec": {"useSchemaDiscovery": True},
                    "granularitySpec": {"rollup": False},
                },
            },
            "samplerConfig": self._config.to_dict(),
        }

        logger.info("Sampling %s source: %s", source_type,
                     io_config.get("topic") or io_config.get("stream"))
        raw = self._client.post_sampler(sample_spec, stage="connect")
        response = SampleResponse.from_dict(raw)
        logger.info("Sampled %d rows (%d indexed)", response.num_rows_read, response.num_rows_indexed)
        return response
