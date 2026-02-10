#!/usr/bin/env python3
"""
Create and submit a streaming ingestion supervisor to Apache Druid.

Supports both Kafka and Kinesis sources. Configuration can come from
a YAML config file, command-line arguments, or a raw JSON spec file.

Usage:
    # From config file (Kafka):
    python scripts/create_supervisor.py --config config/default.yaml

    # From command line (Kafka):
    python scripts/create_supervisor.py \\
        --source-type kafka \\
        --bootstrap-servers localhost:9092 \\
        --topic my-events \\
        --datasource my_events

    # From command line (Kinesis):
    python scripts/create_supervisor.py \\
        --source-type kinesis \\
        --stream my-stream \\
        --region us-east-1 \\
        --datasource my_events

    # From raw JSON spec file:
    python scripts/create_supervisor.py --spec-file supervisor_spec.json

    # Submit in suspended state:
    python scripts/create_supervisor.py --config config/default.yaml --suspended
"""

import argparse
import json
import logging
import sys
from pathlib import Path

import yaml

# Ensure the src directory is on the path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from druid_streaming.client import DruidClient
from druid_streaming.models.supervisor import (
    DataSchema,
    IoConfig,
    SupervisorSpec,
    TuningConfig,
)
from druid_streaming.supervisor import SupervisorManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_config(path: str) -> dict:
    """Load YAML configuration file."""
    with open(path) as f:
        return yaml.safe_load(f)


def build_spec_from_config(cfg: dict, args: argparse.Namespace) -> SupervisorSpec:
    """Build a SupervisorSpec from merged config + CLI args."""
    sup_cfg = cfg.get("supervisor", {})
    source_type = args.source_type or sup_cfg.get("source_type", "kafka")

    # Resolve source-specific settings
    if source_type == "kafka":
        kafka_cfg = sup_cfg.get("kafka", {})
        bootstrap_servers = args.bootstrap_servers or kafka_cfg.get("bootstrap_servers", "localhost:9092")
        topic = args.topic or kafka_cfg.get("topic", "my-topic")
        io_config = IoConfig(
            source_type="kafka",
            topic=topic,
            bootstrap_servers=bootstrap_servers,
            consumer_properties=kafka_cfg.get("consumer_properties"),
            use_earliest_offset=sup_cfg.get("ingestion", {}).get("use_earliest_offset", True),
            input_format=sup_cfg.get("ingestion", {}).get("input_format", {"type": "json"}),
            task_duration=sup_cfg.get("ingestion", {}).get("task_duration", "PT3600S"),
            completion_timeout=sup_cfg.get("ingestion", {}).get("completion_timeout", "PT1800S"),
        )
    else:
        kinesis_cfg = sup_cfg.get("kinesis", {})
        io_config = IoConfig(
            source_type="kinesis",
            stream=args.stream or kinesis_cfg.get("stream", "my-stream"),
            aws_region=args.region or kinesis_cfg.get("region", "us-east-1"),
            endpoint=kinesis_cfg.get("endpoint") or None,
            use_earliest_offset=sup_cfg.get("ingestion", {}).get("use_earliest_offset", True),
            input_format=sup_cfg.get("ingestion", {}).get("input_format", {"type": "json"}),
            task_duration=sup_cfg.get("ingestion", {}).get("task_duration", "PT3600S"),
            completion_timeout=sup_cfg.get("ingestion", {}).get("completion_timeout", "PT1800S"),
        )

    schema_cfg = sup_cfg.get("schema", {})
    datasource = args.datasource or schema_cfg.get("datasource", "my-datasource")
    data_schema = DataSchema(
        data_source=datasource,
        timestamp_spec={
            "column": schema_cfg.get("timestamp_column", "__time"),
            "format": schema_cfg.get("timestamp_format", "iso"),
        },
        granularity_spec={
            "type": "uniform",
            "segmentGranularity": schema_cfg.get("segment_granularity", "HOUR"),
            "queryGranularity": schema_cfg.get("query_granularity", "none"),
            "rollup": schema_cfg.get("rollup", False),
        },
    )

    tuning_cfg = sup_cfg.get("tuning", {})
    tuning_config = TuningConfig(
        source_type=source_type,
        max_rows_in_memory=tuning_cfg.get("max_rows_in_memory", 1_000_000),
        max_bytes_in_memory=tuning_cfg.get("max_bytes_in_memory", 0),
        max_rows_per_segment=tuning_cfg.get("max_rows_per_segment", 5_000_000),
        intermediate_persist_period=tuning_cfg.get("intermediate_persist_period", "PT10M"),
        max_pending_persists=tuning_cfg.get("max_pending_persists", 0),
        report_parse_exceptions=tuning_cfg.get("report_parse_exceptions", False),
    )

    return SupervisorSpec(
        source_type=source_type,
        data_schema=data_schema,
        io_config=io_config,
        tuning_config=tuning_config,
        suspended=args.suspended,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--config", default="config/default.yaml",
                        help="Path to YAML config file (default: config/default.yaml)")
    parser.add_argument("--spec-file", help="Path to a raw JSON supervisor spec file")
    parser.add_argument("--druid-url", help="Druid Router URL (overrides config)")
    parser.add_argument("--source-type", choices=["kafka", "kinesis"],
                        help="Streaming source type")
    parser.add_argument("--bootstrap-servers", help="Kafka bootstrap servers")
    parser.add_argument("--topic", help="Kafka topic name")
    parser.add_argument("--stream", help="Kinesis stream name")
    parser.add_argument("--region", help="AWS region for Kinesis")
    parser.add_argument("--datasource", help="Druid datasource name")
    parser.add_argument("--suspended", action="store_true",
                        help="Submit the supervisor in a suspended state")
    args = parser.parse_args()

    # Load config if available
    cfg: dict = {}
    config_path = Path(args.config)
    if config_path.exists():
        cfg = load_config(str(config_path))
        logger.info("Loaded configuration from %s", config_path)

    # Determine Druid URL
    druid_cfg = cfg.get("druid", {})
    druid_url = args.druid_url or druid_cfg.get("router_url", "http://localhost:8888")
    timeout = druid_cfg.get("timeout", 30)
    auth = None
    if druid_cfg.get("username"):
        auth = (druid_cfg["username"], druid_cfg["password"])

    with DruidClient(router_url=druid_url, timeout=timeout, auth=auth) as client:
        manager = SupervisorManager(client)

        if args.spec_file:
            # Submit raw JSON spec
            spec_path = Path(args.spec_file)
            spec_json = json.loads(spec_path.read_text())
            supervisor_id = manager.submit_from_json(spec_json)
        else:
            # Build spec from config + args
            spec = build_spec_from_config(cfg, args)
            supervisor_id = manager.submit(spec)

        logger.info("Supervisor created successfully: %s", supervisor_id)
        print(f"Supervisor ID: {supervisor_id}")


if __name__ == "__main__":
    main()
