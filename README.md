# Apache Druid Streaming Ingestion Management

> A Python toolkit for creating, monitoring, and managing Kafka/Kinesis streaming ingestion supervisors in Apache Druid.

## Overview

### What is this?

This project provides a command-line interface and Python library for managing the full lifecycle of streaming ingestion in Apache Druid. It wraps Druid's Overlord REST API to let you create supervisors, monitor their health and lag, perform operational actions (suspend, resume, reset, terminate), and inspect spec history — all without the web console.

### Why use this?

Streaming ingestion supervisors in Druid require ongoing operational attention: monitoring lag, resetting offsets when issues occur, suspending during maintenance windows, and tracking configuration changes. This toolkit automates these tasks, making it suitable for:

- **CI/CD pipelines** that provision Druid ingestion as part of infrastructure-as-code
- **Operations teams** that need scriptable supervisor management
- **Monitoring systems** that poll supervisor health programmatically

Without this, you'd need to either use the Druid web console manually or write raw HTTP calls against the Overlord API.

### When to use this?

Use this when you need to programmatically manage Druid streaming ingestion — creating Kafka or Kinesis supervisors, monitoring their health, or performing lifecycle operations at scale.

**Example use cases:**
- Provision a new Kafka ingestion supervisor from a deployment script
- Build an alerting pipeline that checks supervisor lag and health
- Reset partition offsets after a data pipeline incident
- Suspend all supervisors during a scheduled Druid cluster maintenance window

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running Apache Druid cluster (Router or Overlord accessible via HTTP)
- For Kafka ingestion: A running Kafka cluster with accessible topics
- For Kinesis ingestion: AWS credentials with Kinesis read access

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-druid-streaming-ingestion-management.git
cd workflow-apache-druid-streaming-ingestion-management
pip install -r requirements.txt
```

### Basic Usage

```bash
# 1. Preview data from a Kafka topic
python scripts/sample_stream.py \
    --source-type kafka \
    --bootstrap-servers localhost:9092 \
    --topic my-events

# 2. Create a supervisor
python scripts/create_supervisor.py \
    --source-type kafka \
    --bootstrap-servers localhost:9092 \
    --topic my-events \
    --datasource my_events

# 3. Monitor the supervisor
python scripts/monitor_supervisor.py --supervisor-id my_events

# 4. Manage the supervisor
python scripts/manage_supervisor.py suspend --supervisor-id my_events
```

---

## Project Structure

```
workflow-apache-druid-streaming-ingestion-management/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml              # Default configuration (Druid URL, tuning, etc.)
├── src/
│   └── druid_streaming/
│       ├── __init__.py
│       ├── client/
│       │   ├── __init__.py
│       │   └── druid_client.py   # Low-level HTTP client for the Overlord API
│       ├── models/
│       │   ├── __init__.py
│       │   └── supervisor.py     # Typed dataclasses (specs, status, stats, etc.)
│       ├── supervisor/
│       │   ├── __init__.py
│       │   └── manager.py        # High-level supervisor lifecycle manager
│       └── sampler/
│           ├── __init__.py
│           └── stream_sampler.py  # Stream data preview via the Druid sampler API
├── scripts/
│   ├── create_supervisor.py      # Create and submit a new supervisor
│   ├── monitor_supervisor.py     # Monitor status, stats, and history
│   ├── manage_supervisor.py      # Lifecycle operations (suspend, resume, etc.)
│   └── sample_stream.py          # Preview data from a Kafka/Kinesis stream
└── tests/
    ├── __init__.py
    └── test_models.py            # Unit tests for data models
```

**Why this structure?** Streaming ingestion management is an operations/infrastructure concern with distinct responsibilities: HTTP communication (`client/`), domain types (`models/`), business logic (`supervisor/`), and data preview (`sampler/`). The `scripts/` directory provides clear CLI entry points that map to the workflow steps: sample → create → monitor → manage. This mirrors how an operator interacts with supervisors in practice.

---

## Configuration

All scripts accept a `--config` flag pointing to a YAML file. The default is `config/default.yaml`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `druid.router_url` | Druid Router or Overlord URL | `http://localhost:8888` |
| `druid.timeout` | HTTP request timeout (seconds) | `30` |
| `supervisor.source_type` | `kafka` or `kinesis` | `kafka` |
| `supervisor.kafka.bootstrap_servers` | Kafka broker addresses | `localhost:9092` |
| `supervisor.kafka.topic` | Kafka topic name | `my-topic` |
| `supervisor.kinesis.stream` | Kinesis stream name | `my-stream` |
| `supervisor.kinesis.region` | AWS region | `us-east-1` |
| `supervisor.schema.datasource` | Target Druid datasource name | `my-datasource` |
| `supervisor.schema.segment_granularity` | Segment time granularity | `HOUR` |
| `supervisor.tuning.max_rows_in_memory` | Max rows buffered in memory | `1000000` |
| `supervisor.ingestion.task_duration` | Task lifetime before handoff | `PT3600S` |
| `sampler.num_rows` | Rows to sample for preview | `500` |

CLI arguments override config file values. For example, `--druid-url` overrides `druid.router_url`.

---

## Detailed Usage

### Step-by-Step Guide

This workflow follows 6 steps matching the Druid streaming ingestion lifecycle:

#### Step 1: Sample Stream Data

Validate connectivity and preview data before creating a supervisor:

```bash
python scripts/sample_stream.py \
    --source-type kafka \
    --bootstrap-servers localhost:9092 \
    --topic my-events \
    --num-rows 100
```

Add `--json` for machine-readable output.

#### Step 2 & 3: Create and Submit a Supervisor

Build a supervisor from config or CLI args:

```bash
# From config file
python scripts/create_supervisor.py --config config/default.yaml

# From CLI args
python scripts/create_supervisor.py \
    --source-type kafka \
    --bootstrap-servers localhost:9092 \
    --topic my-events \
    --datasource my_events

# Submit in suspended state (won't start consuming until resumed)
python scripts/create_supervisor.py --config config/default.yaml --suspended

# From a raw JSON spec file
python scripts/create_supervisor.py --spec-file my_supervisor_spec.json
```

#### Step 4: Monitor Supervisor Health

```bash
# One-time status check
python scripts/monitor_supervisor.py --supervisor-id my_events

# List all supervisors
python scripts/monitor_supervisor.py --list

# Continuous monitoring
python scripts/monitor_supervisor.py --supervisor-id my_events --watch --interval 10

# Per-task ingestion statistics
python scripts/monitor_supervisor.py --supervisor-id my_events --stats

# Spec version history
python scripts/monitor_supervisor.py --supervisor-id my_events --history
```

#### Step 5: Operational Management

```bash
# Suspend (preserves offsets)
python scripts/manage_supervisor.py suspend --supervisor-id my_events

# Resume
python scripts/manage_supervisor.py resume --supervisor-id my_events

# Hard reset (clears checkpoints — use with caution)
python scripts/manage_supervisor.py reset --supervisor-id my_events

# Terminate (permanent)
python scripts/manage_supervisor.py terminate --supervisor-id my_events

# Reset specific partition offsets
python scripts/manage_supervisor.py reset-offsets \
    --supervisor-id my_events \
    --type kafka \
    --stream my-events \
    --offsets '{"0": 1000, "1": 2000}'

# Bulk operations
python scripts/manage_supervisor.py suspend-all
python scripts/manage_supervisor.py resume-all
```

#### Step 6: Spec Management

View configuration history and compare versions:

```bash
python scripts/monitor_supervisor.py --supervisor-id my_events --history
```

### Python Library Usage

You can also use the library directly:

```python
from druid_streaming.client import DruidClient
from druid_streaming.supervisor import SupervisorManager
from druid_streaming.sampler import StreamSampler
from druid_streaming.models import SupervisorSpec, DataSchema, IoConfig

# Initialize
client = DruidClient(router_url="http://localhost:8888")
manager = SupervisorManager(client)

# Create a supervisor
spec = SupervisorSpec(
    source_type="kafka",
    data_schema=DataSchema(data_source="my_events"),
    io_config=IoConfig(
        source_type="kafka",
        topic="my-events",
        bootstrap_servers="localhost:9092",
    ),
)
supervisor_id = manager.submit(spec)

# Monitor
status = manager.get_status(supervisor_id)
print(f"Healthy: {status.healthy}, Lag: {status.aggregate_lag}")

# Manage
manager.suspend(supervisor_id)
manager.resume(supervisor_id)

client.close()
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

The project uses type hints throughout and follows standard Python conventions. Run type checking with:

```bash
pip install mypy
mypy src/
```

---

## References

- [Apache Druid Streaming Ingestion Documentation](https://druid.apache.org/docs/latest/ingestion/index.html#streaming)
- [Kafka Ingestion Extension](https://druid.apache.org/docs/latest/development/extensions-core/kafka-ingestion.html)
- [Kinesis Ingestion Extension](https://druid.apache.org/docs/latest/development/extensions-core/kinesis-ingestion.html)
- [Druid Supervisor API Reference](https://druid.apache.org/docs/latest/api-reference/supervisor-api)
- [Apache Druid Source Repository](https://github.com/apache/druid)

---

## License

Apache License 2.0
