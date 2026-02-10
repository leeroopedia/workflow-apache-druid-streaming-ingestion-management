#!/usr/bin/env python3
"""
Preview data from a Kafka or Kinesis stream using the Druid sampler API.

Use this to validate connectivity and inspect data format before
creating a full supervisor.

Usage:
    # Sample from Kafka:
    python scripts/sample_stream.py \\
        --source-type kafka \\
        --bootstrap-servers localhost:9092 \\
        --topic my-events

    # Sample from Kinesis:
    python scripts/sample_stream.py \\
        --source-type kinesis \\
        --stream my-stream \\
        --region us-east-1

    # Custom sample size:
    python scripts/sample_stream.py \\
        --source-type kafka \\
        --bootstrap-servers localhost:9092 \\
        --topic my-events \\
        --num-rows 100

    # Output as JSON:
    python scripts/sample_stream.py \\
        --source-type kafka \\
        --bootstrap-servers localhost:9092 \\
        --topic my-events \\
        --json
"""

import argparse
import json
import logging
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from druid_streaming.client import DruidClient
from druid_streaming.models.supervisor import SamplerConfig
from druid_streaming.sampler import StreamSampler

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--config", default="config/default.yaml",
                        help="Path to YAML config file")
    parser.add_argument("--druid-url", help="Druid Router URL")
    parser.add_argument("--source-type", required=True, choices=["kafka", "kinesis"],
                        help="Streaming source type")
    parser.add_argument("--bootstrap-servers", help="Kafka bootstrap servers")
    parser.add_argument("--topic", help="Kafka topic name")
    parser.add_argument("--stream", help="Kinesis stream name")
    parser.add_argument("--region", default="us-east-1", help="AWS region for Kinesis")
    parser.add_argument("--num-rows", type=int, default=500,
                        help="Number of rows to sample (default: 500)")
    parser.add_argument("--timeout-ms", type=int, default=15000,
                        help="Sampler timeout in milliseconds (default: 15000)")
    parser.add_argument("--json", action="store_true", dest="output_json",
                        help="Output raw JSON")
    args = parser.parse_args()

    cfg: dict = {}
    config_path = Path(args.config)
    if config_path.exists():
        cfg = yaml.safe_load(config_path.read_text())

    druid_cfg = cfg.get("druid", {})
    druid_url = args.druid_url or druid_cfg.get("router_url", "http://localhost:8888")
    timeout = druid_cfg.get("timeout", 30)
    auth = None
    if druid_cfg.get("username"):
        auth = (druid_cfg["username"], druid_cfg["password"])

    sampler_config = SamplerConfig(num_rows=args.num_rows, timeout_ms=args.timeout_ms)

    with DruidClient(router_url=druid_url, timeout=timeout, auth=auth) as client:
        sampler = StreamSampler(client, sampler_config=sampler_config)

        if args.source_type == "kafka":
            if not args.bootstrap_servers or not args.topic:
                parser.error("--bootstrap-servers and --topic are required for Kafka")
            response = sampler.sample_kafka(
                bootstrap_servers=args.bootstrap_servers,
                topic=args.topic,
            )
        else:
            if not args.stream:
                parser.error("--stream is required for Kinesis")
            response = sampler.sample_kinesis(
                stream=args.stream,
                region=args.region,
            )

        print(f"\nSampled {response.num_rows_read} rows ({response.num_rows_indexed} indexed)\n")

        if args.output_json:
            rows = [
                {"input": e.input, "parsed": e.parsed, "error": e.error}
                for e in response.data
            ]
            print(json.dumps(rows, indent=2, default=str))
        else:
            for i, entry in enumerate(response.data[:20], 1):
                if entry.error:
                    print(f"  Row {i}: ERROR - {entry.error}")
                elif entry.parsed:
                    fields = ", ".join(f"{k}={v}" for k, v in list(entry.parsed.items())[:5])
                    print(f"  Row {i}: {fields}")
                else:
                    fields = ", ".join(f"{k}={v}" for k, v in list(entry.input.items())[:5])
                    print(f"  Row {i} (raw): {fields}")

            if len(response.data) > 20:
                print(f"\n  ... and {len(response.data) - 20} more rows")
        print()


if __name__ == "__main__":
    main()
