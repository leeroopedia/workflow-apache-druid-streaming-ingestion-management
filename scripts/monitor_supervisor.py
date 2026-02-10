#!/usr/bin/env python3
"""
Monitor streaming ingestion supervisors in Apache Druid.

Displays supervisor status, lag metrics, task statistics,
and health information. Supports continuous polling mode.

Usage:
    # Show status of a specific supervisor:
    python scripts/monitor_supervisor.py --supervisor-id my_events

    # List all supervisors:
    python scripts/monitor_supervisor.py --list

    # Continuous monitoring with 10-second intervals:
    python scripts/monitor_supervisor.py --supervisor-id my_events --watch --interval 10

    # Show per-task statistics:
    python scripts/monitor_supervisor.py --supervisor-id my_events --stats

    # Show spec history:
    python scripts/monitor_supervisor.py --supervisor-id my_events --history
"""

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from druid_streaming.client import DruidClient
from druid_streaming.supervisor import SupervisorManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def print_supervisor_list(manager: SupervisorManager) -> None:
    """Print a table of all supervisors."""
    supervisors = manager.list_supervisors()
    if not supervisors:
        print("No supervisors found.")
        return

    print(f"\n{'ID':<30} {'Type':<10} {'Source':<30} {'State':<20} {'Suspended'}")
    print("-" * 100)
    for sup in supervisors:
        sup_id = sup.get("id", "unknown")
        spec = sup.get("spec", {})
        tuning = spec.get("tuningConfig", spec.get("spec", {}).get("tuningConfig", {}))
        io = spec.get("ioConfig", spec.get("spec", {}).get("ioConfig", {}))
        sup_type = tuning.get("type", "unknown")
        source = io.get("topic") or io.get("stream") or "n/a"
        state = sup.get("detailedState", sup.get("state", "unknown"))
        suspended = "Yes" if sup.get("suspended", False) else "No"
        print(f"{sup_id:<30} {sup_type:<10} {source:<30} {state:<20} {suspended}")
    print()


def print_status(manager: SupervisorManager, supervisor_id: str) -> None:
    """Print detailed status for a supervisor."""
    status = manager.get_status(supervisor_id)

    print(f"\n{'=' * 60}")
    print(f"Supervisor: {status.supervisor_id}")
    print(f"{'=' * 60}")
    print(f"  Datasource:      {status.datasource}")
    print(f"  Stream:          {status.stream}")
    print(f"  State:           {status.detailed_state}")
    print(f"  Healthy:         {'Yes' if status.healthy else 'NO'}")
    print(f"  Suspended:       {'Yes' if status.suspended else 'No'}")
    print(f"  Partitions:      {status.partitions}")
    print(f"  Replicas:        {status.replicas}")
    print(f"  Aggregate Lag:   {status.aggregate_lag}")
    print(f"  Generation Time: {status.generation_time}")

    if status.latest_offsets:
        print(f"\n  Latest Offsets:")
        for partition, offset in sorted(status.latest_offsets.items(), key=lambda x: int(x[0])):
            lag = status.minimum_lag.get(partition, 0)
            print(f"    Partition {partition}: offset={offset}, lag={lag}")

    if status.active_tasks:
        print(f"\n  Active Tasks ({len(status.active_tasks)}):")
        for task in status.active_tasks:
            total_lag = sum(task.lag.values())
            print(f"    {task.id}: remaining={task.remaining_seconds}s, lag={total_lag}")

    if status.publishing_tasks:
        print(f"\n  Publishing Tasks ({len(status.publishing_tasks)}):")
        for task in status.publishing_tasks:
            print(f"    {task.id}")

    print()


def print_stats(manager: SupervisorManager, supervisor_id: str) -> None:
    """Print per-task ingestion statistics."""
    stats = manager.get_stats(supervisor_id)

    print(f"\nStatistics for supervisor: {stats.supervisor_id}")
    print(f"{'Group':<15} {'Task':<40} {'Processed':>12} {'Errors':>8} {'Unparseable':>12} {'1m Rate':>10}")
    print("-" * 105)

    for ts in stats.task_stats:
        rate_1m = ts.avg_1m.processed
        print(
            f"{ts.group_id:<15} {ts.task_id:<40} "
            f"{ts.totals.processed:>12,} {ts.totals.processed_with_error:>8} "
            f"{ts.totals.unparseable:>12} {rate_1m:>10,}"
        )
    print()


def print_history(manager: SupervisorManager, supervisor_id: str) -> None:
    """Print spec version history."""
    history = manager.get_history(supervisor_id)

    if not history:
        print(f"No history found for supervisor: {supervisor_id}")
        return

    print(f"\nSpec History for supervisor: {supervisor_id}")
    print(f"{'#':<4} {'Version':<30}")
    print("-" * 40)

    for i, entry in enumerate(history, 1):
        print(f"{i:<4} {entry.version:<30}")

    # Print the latest spec
    if history:
        print(f"\nLatest spec (version: {history[0].version}):")
        print(json.dumps(history[0].spec, indent=2))
    print()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--config", default="config/default.yaml",
                        help="Path to YAML config file")
    parser.add_argument("--druid-url", help="Druid Router URL")
    parser.add_argument("--supervisor-id", help="Supervisor ID to monitor")
    parser.add_argument("--list", action="store_true",
                        help="List all supervisors")
    parser.add_argument("--stats", action="store_true",
                        help="Show per-task ingestion statistics")
    parser.add_argument("--history", action="store_true",
                        help="Show spec version history")
    parser.add_argument("--watch", action="store_true",
                        help="Continuously poll status")
    parser.add_argument("--interval", type=float, default=5.0,
                        help="Poll interval in seconds for --watch mode (default: 5)")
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

    with DruidClient(router_url=druid_url, timeout=timeout, auth=auth) as client:
        manager = SupervisorManager(client)

        if args.list:
            print_supervisor_list(manager)
            return

        if not args.supervisor_id:
            parser.error("--supervisor-id is required (or use --list)")

        if args.history:
            print_history(manager, args.supervisor_id)
            return

        if args.stats:
            print_stats(manager, args.supervisor_id)
            return

        if args.watch:
            print(f"Watching supervisor {args.supervisor_id} (Ctrl+C to stop)...")
            try:
                while True:
                    print_status(manager, args.supervisor_id)
                    time.sleep(args.interval)
            except KeyboardInterrupt:
                print("\nStopped.")
        else:
            print_status(manager, args.supervisor_id)


if __name__ == "__main__":
    main()
