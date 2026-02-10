#!/usr/bin/env python3
"""
Perform lifecycle operations on Druid streaming supervisors.

Supports suspend, resume, hard-reset, terminate, and offset reset
for individual supervisors, plus bulk operations on all supervisors.

Usage:
    # Suspend a supervisor:
    python scripts/manage_supervisor.py suspend --supervisor-id my_events

    # Resume a supervisor:
    python scripts/manage_supervisor.py resume --supervisor-id my_events

    # Hard reset (clears checkpoints — may cause data duplication):
    python scripts/manage_supervisor.py reset --supervisor-id my_events

    # Terminate a supervisor:
    python scripts/manage_supervisor.py terminate --supervisor-id my_events

    # Reset offsets for specific partitions:
    python scripts/manage_supervisor.py reset-offsets \\
        --supervisor-id my_events \\
        --type kafka \\
        --stream my-topic \\
        --offsets '{"0": 1000, "1": 2000}'

    # Bulk operations:
    python scripts/manage_supervisor.py suspend-all
    python scripts/manage_supervisor.py resume-all
    python scripts/manage_supervisor.py terminate-all
"""

import argparse
import json
import logging
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from druid_streaming.client import DruidClient
from druid_streaming.models.supervisor import ResetOffsetsRequest
from druid_streaming.supervisor import SupervisorManager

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

    subparsers = parser.add_subparsers(dest="action", help="Supervisor action")
    subparsers.required = True

    # Individual operations
    for action_name in ("suspend", "resume", "reset", "terminate"):
        sub = subparsers.add_parser(action_name, help=f"{action_name.capitalize()} a supervisor")
        sub.add_argument("--supervisor-id", required=True, help="Supervisor ID")

    # Reset offsets
    reset_offsets = subparsers.add_parser("reset-offsets", help="Reset partition offsets")
    reset_offsets.add_argument("--supervisor-id", required=True, help="Supervisor ID")
    reset_offsets.add_argument("--type", required=True, choices=["kafka", "kinesis"],
                               help="Supervisor type")
    reset_offsets.add_argument("--stream", required=True, help="Topic or stream name")
    reset_offsets.add_argument("--offsets", required=True,
                               help='JSON map of partition → offset, e.g. \'{"0": 1000}\'')

    # Bulk operations
    subparsers.add_parser("suspend-all", help="Suspend all supervisors")
    subparsers.add_parser("resume-all", help="Resume all supervisors")
    subparsers.add_parser("terminate-all", help="Terminate all supervisors")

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

        if args.action == "suspend":
            manager.suspend(args.supervisor_id)
            print(f"Supervisor {args.supervisor_id} suspended.")

        elif args.action == "resume":
            manager.resume(args.supervisor_id)
            print(f"Supervisor {args.supervisor_id} resumed.")

        elif args.action == "reset":
            confirm = input(
                f"Hard-resetting supervisor '{args.supervisor_id}' will clear checkpoints.\n"
                "This may cause data duplication or loss. Continue? [y/N]: "
            )
            if confirm.lower() != "y":
                print("Aborted.")
                return
            manager.hard_reset(args.supervisor_id)
            print(f"Supervisor {args.supervisor_id} has been hard-reset.")

        elif args.action == "terminate":
            confirm = input(
                f"Terminating supervisor '{args.supervisor_id}' is permanent.\n"
                "Continue? [y/N]: "
            )
            if confirm.lower() != "y":
                print("Aborted.")
                return
            manager.terminate(args.supervisor_id)
            print(f"Supervisor {args.supervisor_id} terminated.")

        elif args.action == "reset-offsets":
            offset_map = json.loads(args.offsets)
            request = ResetOffsetsRequest(
                supervisor_type=args.type,
                stream=args.stream,
                partition_offset_map=offset_map,
            )
            manager.reset_offsets(args.supervisor_id, request)
            print(f"Offsets reset for supervisor {args.supervisor_id}: {offset_map}")

        elif args.action == "suspend-all":
            manager.suspend_all()
            print("All supervisors suspended.")

        elif args.action == "resume-all":
            manager.resume_all()
            print("All supervisors resumed.")

        elif args.action == "terminate-all":
            confirm = input("Terminate ALL supervisors? This is irreversible. [y/N]: ")
            if confirm.lower() != "y":
                print("Aborted.")
                return
            manager.terminate_all()
            print("All supervisors terminated.")


if __name__ == "__main__":
    main()
