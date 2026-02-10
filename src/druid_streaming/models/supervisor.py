"""
Data models for Druid supervisor resources.

Defines typed dataclasses for supervisor specs, status payloads,
statistics, history entries, and sampler requests/responses.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# ---------------------------------------------------------------------------
# Supervisor specification
# ---------------------------------------------------------------------------

@dataclass
class DataSchema:
    """Schema definition for ingested data."""

    data_source: str
    timestamp_spec: Dict[str, Any] = field(default_factory=lambda: {
        "column": "__time",
        "format": "iso",
    })
    dimensions_spec: Dict[str, Any] = field(default_factory=lambda: {
        "useSchemaDiscovery": True,
    })
    granularity_spec: Dict[str, Any] = field(default_factory=lambda: {
        "type": "uniform",
        "segmentGranularity": "HOUR",
        "queryGranularity": "none",
        "rollup": False,
    })
    transforms_spec: Optional[Dict[str, Any]] = None
    metrics_spec: Optional[List[Dict[str, Any]]] = None

    def to_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {
            "dataSource": self.data_source,
            "timestampSpec": self.timestamp_spec,
            "dimensionsSpec": self.dimensions_spec,
            "granularitySpec": self.granularity_spec,
        }
        if self.transforms_spec:
            d["transformSpec"] = self.transforms_spec
        if self.metrics_spec:
            d["metricsSpec"] = self.metrics_spec
        return d


@dataclass
class IoConfig:
    """I/O configuration for streaming ingestion."""

    source_type: str  # "kafka" or "kinesis"
    # Kafka fields
    topic: Optional[str] = None
    bootstrap_servers: Optional[str] = None
    consumer_properties: Optional[Dict[str, str]] = None
    # Kinesis fields
    stream: Optional[str] = None
    endpoint: Optional[str] = None
    aws_region: Optional[str] = None
    # Common fields
    use_earliest_offset: bool = True
    input_format: Dict[str, Any] = field(default_factory=lambda: {"type": "json"})
    task_duration: str = "PT3600S"
    completion_timeout: str = "PT1800S"

    def to_dict(self) -> Dict[str, Any]:
        d: Dict[str, Any] = {"type": self.source_type}

        if self.source_type == "kafka":
            d["topic"] = self.topic
            consumer_props = dict(self.consumer_properties or {})
            consumer_props["bootstrap.servers"] = self.bootstrap_servers or ""
            d["consumerProperties"] = consumer_props
            d["useEarliestOffset"] = self.use_earliest_offset
        elif self.source_type == "kinesis":
            d["stream"] = self.stream
            d["endpoint"] = self.endpoint or f"kinesis.{self.aws_region or 'us-east-1'}.amazonaws.com"
            d["awsAssumedRoleArn"] = None
            d["useEarliestSequenceNumber"] = self.use_earliest_offset

        d["inputFormat"] = self.input_format
        d["taskDuration"] = self.task_duration
        d["completionTimeout"] = self.completion_timeout
        return d


@dataclass
class TuningConfig:
    """Tuning parameters for streaming ingestion tasks."""

    source_type: str  # "kafka" or "kinesis"
    max_rows_in_memory: int = 1_000_000
    max_bytes_in_memory: int = 0
    max_rows_per_segment: int = 5_000_000
    max_total_rows: Optional[int] = None
    intermediate_persist_period: str = "PT10M"
    max_pending_persists: int = 0
    report_parse_exceptions: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.source_type,
            "maxRowsInMemory": self.max_rows_in_memory,
            "maxBytesInMemory": self.max_bytes_in_memory,
            "maxRowsPerSegment": self.max_rows_per_segment,
            "intermediatePersistPeriod": self.intermediate_persist_period,
            "maxPendingPersists": self.max_pending_persists,
            "reportParseExceptions": self.report_parse_exceptions,
        }


@dataclass
class SupervisorSpec:
    """Complete supervisor specification for submission to the Druid Overlord."""

    source_type: str  # "kafka" or "kinesis"
    data_schema: DataSchema
    io_config: IoConfig
    tuning_config: Optional[TuningConfig] = None
    suspended: bool = False

    def to_dict(self) -> Dict[str, Any]:
        tuning = self.tuning_config or TuningConfig(source_type=self.source_type)
        d: Dict[str, Any] = {
            "type": self.source_type,
            "spec": {
                "dataSchema": self.data_schema.to_dict(),
                "ioConfig": self.io_config.to_dict(),
                "tuningConfig": tuning.to_dict(),
            },
        }
        if self.suspended:
            d["suspended"] = True
        return d


# ---------------------------------------------------------------------------
# Supervisor status
# ---------------------------------------------------------------------------

@dataclass
class SupervisorStatusTask:
    """Status of an individual indexing task within a supervisor."""

    id: str
    starting_offsets: Dict[str, int]
    current_offsets: Dict[str, int]
    lag: Dict[str, int]
    start_time: str
    remaining_seconds: int
    type: str

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> SupervisorStatusTask:
        return cls(
            id=data.get("id", ""),
            starting_offsets=data.get("startingOffsets", {}),
            current_offsets=data.get("currentOffsets", {}),
            lag=data.get("lag", {}),
            start_time=data.get("startTime", ""),
            remaining_seconds=int(data.get("remainingSeconds", 0)),
            type=data.get("type", ""),
        )


@dataclass
class SupervisorStatus:
    """Full status response from /druid/indexer/v1/supervisor/{id}/status."""

    supervisor_id: str
    datasource: str
    stream: str
    state: str
    detailed_state: str
    healthy: bool
    suspended: bool
    partitions: int
    replicas: int
    aggregate_lag: int
    latest_offsets: Dict[str, int]
    minimum_lag: Dict[str, int]
    active_tasks: List[SupervisorStatusTask]
    publishing_tasks: List[SupervisorStatusTask]
    generation_time: str = ""

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> SupervisorStatus:
        payload = data.get("payload", data)
        return cls(
            supervisor_id=data.get("id", payload.get("id", "")),
            datasource=payload.get("dataSource", ""),
            stream=payload.get("stream", ""),
            state=payload.get("state", ""),
            detailed_state=payload.get("detailedState", ""),
            healthy=payload.get("healthy", False),
            suspended=payload.get("suspended", False),
            partitions=int(payload.get("partitions", 0)),
            replicas=int(payload.get("replicas", 0)),
            aggregate_lag=int(payload.get("aggregateLag", 0)),
            latest_offsets={
                str(k): int(v)
                for k, v in (payload.get("latestOffsets") or {}).items()
            },
            minimum_lag={
                str(k): int(v)
                for k, v in (payload.get("minimumLag") or {}).items()
            },
            active_tasks=[
                SupervisorStatusTask.from_dict(t)
                for t in (payload.get("activeTasks") or [])
            ],
            publishing_tasks=[
                SupervisorStatusTask.from_dict(t)
                for t in (payload.get("publishingTasks") or [])
            ],
            generation_time=data.get("generationTime", ""),
        )


# ---------------------------------------------------------------------------
# Supervisor statistics
# ---------------------------------------------------------------------------

@dataclass
class RowStatsCounter:
    """Ingestion counters for a single time window."""

    processed: int = 0
    processed_bytes: int = 0
    processed_with_error: int = 0
    thrown_away: int = 0
    unparseable: int = 0

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> RowStatsCounter:
        return cls(
            processed=int(data.get("processed", 0)),
            processed_bytes=int(data.get("processedBytes", 0)),
            processed_with_error=int(data.get("processedWithError", 0)),
            thrown_away=int(data.get("thrownAway", 0)),
            unparseable=int(data.get("unparseable", 0)),
        )


@dataclass
class TaskStats:
    """Per-task ingestion statistics with moving averages."""

    group_id: str
    task_id: str
    totals: RowStatsCounter
    avg_1m: RowStatsCounter
    avg_5m: RowStatsCounter
    avg_15m: RowStatsCounter

    @classmethod
    def from_raw(cls, group_id: str, task_id: str, data: Dict[str, Any]) -> TaskStats:
        build = data.get("movingAverages", {}).get("buildSegments", {})
        totals_data = data.get("totals", {}).get("buildSegments", {})
        return cls(
            group_id=group_id,
            task_id=task_id,
            totals=RowStatsCounter.from_dict(totals_data),
            avg_1m=RowStatsCounter.from_dict(build.get("1m", {})),
            avg_5m=RowStatsCounter.from_dict(build.get("5m", {})),
            avg_15m=RowStatsCounter.from_dict(build.get("15m", {})),
        )


@dataclass
class SupervisorStats:
    """Aggregate statistics for a supervisor (all task groups)."""

    supervisor_id: str
    task_stats: List[TaskStats]

    @classmethod
    def from_dict(cls, supervisor_id: str, data: Dict[str, Any]) -> SupervisorStats:
        entries: List[TaskStats] = []
        for group_id, tasks in data.items():
            for task_id, row_stats in tasks.items():
                entries.append(TaskStats.from_raw(group_id, task_id, row_stats))
        return cls(supervisor_id=supervisor_id, task_stats=entries)


# ---------------------------------------------------------------------------
# Supervisor history
# ---------------------------------------------------------------------------

@dataclass
class SupervisorHistoryEntry:
    """A single spec version from the supervisor history."""

    version: str
    spec: Dict[str, Any]

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> SupervisorHistoryEntry:
        return cls(
            version=data.get("version", ""),
            spec=data.get("spec", {}),
        )


# ---------------------------------------------------------------------------
# Offset reset
# ---------------------------------------------------------------------------

PartitionOffsetMap = Dict[str, int]


@dataclass
class ResetOffsetsRequest:
    """Request body for the /resetOffsets endpoint."""

    supervisor_type: str  # "kafka" or "kinesis"
    stream: str
    partition_offset_map: PartitionOffsetMap

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.supervisor_type,
            "partitions": {
                "type": "end",
                "stream": self.stream,
                "partitionOffsetMap": {
                    str(k): int(v) for k, v in self.partition_offset_map.items()
                },
            },
        }


# ---------------------------------------------------------------------------
# Sampler
# ---------------------------------------------------------------------------

@dataclass
class SamplerConfig:
    """Configuration for the Druid sampler API."""

    num_rows: int = 500
    timeout_ms: int = 15_000

    def to_dict(self) -> Dict[str, Any]:
        return {
            "numRows": self.num_rows,
            "timeoutMs": self.timeout_ms,
        }


@dataclass
class SampleEntry:
    """A single row returned by the sampler."""

    input: Dict[str, Any]
    parsed: Optional[Dict[str, Any]] = None
    unparseable: bool = False
    error: Optional[str] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> SampleEntry:
        return cls(
            input=data.get("input", {}),
            parsed=data.get("parsed"),
            unparseable=data.get("unparseable", False),
            error=data.get("error"),
        )


@dataclass
class SampleResponse:
    """Response from the Druid sampler endpoint."""

    data: List[SampleEntry]
    num_rows_read: int = 0
    num_rows_indexed: int = 0

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> SampleResponse:
        return cls(
            data=[SampleEntry.from_dict(e) for e in data.get("data", [])],
            num_rows_read=int(data.get("numRowsRead", 0)),
            num_rows_indexed=int(data.get("numRowsIndexed", 0)),
        )
