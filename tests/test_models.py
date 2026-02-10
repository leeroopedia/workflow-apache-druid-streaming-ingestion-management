"""Tests for supervisor data models."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from druid_streaming.models.supervisor import (
    DataSchema,
    IoConfig,
    PartitionOffsetMap,
    ResetOffsetsRequest,
    RowStatsCounter,
    SampleEntry,
    SampleResponse,
    SamplerConfig,
    SupervisorHistoryEntry,
    SupervisorSpec,
    SupervisorStats,
    SupervisorStatus,
    SupervisorStatusTask,
    TaskStats,
    TuningConfig,
)


class TestSupervisorSpec:
    def test_kafka_spec_to_dict(self) -> None:
        spec = SupervisorSpec(
            source_type="kafka",
            data_schema=DataSchema(data_source="test_ds"),
            io_config=IoConfig(
                source_type="kafka",
                topic="test-topic",
                bootstrap_servers="broker:9092",
            ),
        )
        d = spec.to_dict()
        assert d["type"] == "kafka"
        assert d["spec"]["dataSchema"]["dataSource"] == "test_ds"
        assert d["spec"]["ioConfig"]["topic"] == "test-topic"
        assert d["spec"]["ioConfig"]["consumerProperties"]["bootstrap.servers"] == "broker:9092"

    def test_kinesis_spec_to_dict(self) -> None:
        spec = SupervisorSpec(
            source_type="kinesis",
            data_schema=DataSchema(data_source="kinesis_ds"),
            io_config=IoConfig(
                source_type="kinesis",
                stream="my-stream",
                aws_region="us-west-2",
            ),
        )
        d = spec.to_dict()
        assert d["type"] == "kinesis"
        assert d["spec"]["ioConfig"]["stream"] == "my-stream"
        assert "kinesis.us-west-2.amazonaws.com" in d["spec"]["ioConfig"]["endpoint"]

    def test_suspended_flag(self) -> None:
        spec = SupervisorSpec(
            source_type="kafka",
            data_schema=DataSchema(data_source="test"),
            io_config=IoConfig(source_type="kafka", topic="t", bootstrap_servers="b:9092"),
            suspended=True,
        )
        d = spec.to_dict()
        assert d["suspended"] is True


class TestSupervisorStatus:
    def test_from_dict(self) -> None:
        raw = {
            "id": "test-supervisor",
            "generationTime": "2024-01-01T00:00:00.000Z",
            "payload": {
                "dataSource": "test_ds",
                "stream": "test-topic",
                "state": "RUNNING",
                "detailedState": "RUNNING",
                "healthy": True,
                "suspended": False,
                "partitions": 3,
                "replicas": 1,
                "aggregateLag": 42,
                "latestOffsets": {"0": 100, "1": 200, "2": 300},
                "minimumLag": {"0": 10, "1": 20, "2": 12},
                "activeTasks": [
                    {
                        "id": "task-1",
                        "startingOffsets": {"0": 90},
                        "currentOffsets": {"0": 100},
                        "lag": {"0": 10},
                        "startTime": "2024-01-01T00:00:00.000Z",
                        "remainingSeconds": 3000,
                        "type": "kafka",
                    }
                ],
                "publishingTasks": [],
            },
        }
        status = SupervisorStatus.from_dict(raw)
        assert status.supervisor_id == "test-supervisor"
        assert status.healthy is True
        assert status.partitions == 3
        assert status.aggregate_lag == 42
        assert len(status.active_tasks) == 1
        assert status.active_tasks[0].id == "task-1"


class TestSupervisorStats:
    def test_from_dict(self) -> None:
        raw = {
            "group-0": {
                "task-abc": {
                    "movingAverages": {
                        "buildSegments": {
                            "1m": {"processed": 100, "processedBytes": 5000},
                            "5m": {"processed": 500, "processedBytes": 25000},
                            "15m": {"processed": 1500, "processedBytes": 75000},
                        }
                    },
                    "totals": {
                        "buildSegments": {
                            "processed": 10000,
                            "processedBytes": 500000,
                            "processedWithError": 2,
                            "thrownAway": 0,
                            "unparseable": 1,
                        }
                    },
                }
            }
        }
        stats = SupervisorStats.from_dict("test-sup", raw)
        assert stats.supervisor_id == "test-sup"
        assert len(stats.task_stats) == 1
        ts = stats.task_stats[0]
        assert ts.group_id == "group-0"
        assert ts.task_id == "task-abc"
        assert ts.totals.processed == 10000
        assert ts.avg_1m.processed == 100


class TestResetOffsetsRequest:
    def test_to_dict(self) -> None:
        req = ResetOffsetsRequest(
            supervisor_type="kafka",
            stream="my-topic",
            partition_offset_map={"0": 1000, "1": 2000},
        )
        d = req.to_dict()
        assert d["type"] == "kafka"
        assert d["partitions"]["type"] == "end"
        assert d["partitions"]["stream"] == "my-topic"
        assert d["partitions"]["partitionOffsetMap"] == {"0": 1000, "1": 2000}


class TestSampleResponse:
    def test_from_dict(self) -> None:
        raw = {
            "data": [
                {"input": {"key": "value"}, "parsed": {"key": "value"}},
                {"input": {"bad": "data"}, "unparseable": True, "error": "parse error"},
            ],
            "numRowsRead": 2,
            "numRowsIndexed": 1,
        }
        resp = SampleResponse.from_dict(raw)
        assert resp.num_rows_read == 2
        assert resp.num_rows_indexed == 1
        assert len(resp.data) == 2
        assert resp.data[0].parsed == {"key": "value"}
        assert resp.data[1].unparseable is True
        assert resp.data[1].error == "parse error"


class TestSamplerConfig:
    def test_to_dict(self) -> None:
        cfg = SamplerConfig(num_rows=100, timeout_ms=5000)
        d = cfg.to_dict()
        assert d == {"numRows": 100, "timeoutMs": 5000}
