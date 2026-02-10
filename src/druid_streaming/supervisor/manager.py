"""
High-level supervisor lifecycle manager.

Provides typed methods that coordinate the Druid client with
domain models for creating, monitoring, and operating on
streaming ingestion supervisors.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Dict, List, Optional

from druid_streaming.client.druid_client import DruidClient
from druid_streaming.models.supervisor import (
    PartitionOffsetMap,
    ResetOffsetsRequest,
    SupervisorHistoryEntry,
    SupervisorSpec,
    SupervisorStats,
    SupervisorStatus,
)

logger = logging.getLogger(__name__)


class SupervisorManager:
    """Manage the full lifecycle of Druid streaming supervisors.

    Args:
        client: An initialized :class:`DruidClient` instance.
    """

    def __init__(self, client: DruidClient) -> None:
        self._client = client

    # ------------------------------------------------------------------
    # Creation
    # ------------------------------------------------------------------

    def submit(
        self,
        spec: SupervisorSpec,
    ) -> str:
        """Submit a supervisor spec and return its ID.

        Args:
            spec: The supervisor specification to submit.

        Returns:
            The supervisor ID assigned by the Overlord.
        """
        spec_dict = spec.to_dict()
        result = self._client.submit_supervisor(spec_dict)
        supervisor_id = result.get("id", spec.data_schema.data_source)
        logger.info("Supervisor submitted: %s", supervisor_id)
        return supervisor_id

    def submit_from_json(
        self,
        spec_json: str | Dict[str, Any],
    ) -> str:
        """Submit a raw JSON spec (string or dict).

        Args:
            spec_json: A JSON string or dict of the full supervisor spec.

        Returns:
            The supervisor ID assigned by the Overlord.
        """
        if isinstance(spec_json, str):
            spec_json = json.loads(spec_json)
        result = self._client.submit_supervisor(spec_json)
        supervisor_id = result.get("id", "")
        logger.info("Supervisor submitted from JSON: %s", supervisor_id)
        return supervisor_id

    # ------------------------------------------------------------------
    # Monitoring
    # ------------------------------------------------------------------

    def get_status(self, supervisor_id: str) -> SupervisorStatus:
        """Fetch the current status of a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        raw = self._client.get_supervisor_status(supervisor_id)
        return SupervisorStatus.from_dict(raw)

    def get_stats(self, supervisor_id: str) -> SupervisorStats:
        """Fetch per-task ingestion statistics.

        Args:
            supervisor_id: The supervisor identifier.
        """
        raw = self._client.get_supervisor_stats(supervisor_id)
        return SupervisorStats.from_dict(supervisor_id, raw)

    def get_history(self, supervisor_id: str, count: int = 100) -> List[SupervisorHistoryEntry]:
        """Fetch the spec version history for a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
            count: Maximum number of history entries.
        """
        raw_list = self._client.get_supervisor_history(supervisor_id, count=count)
        return [SupervisorHistoryEntry.from_dict(entry) for entry in raw_list]

    def list_supervisors(self) -> List[Dict[str, Any]]:
        """List all supervisors with their full specs."""
        return self._client.list_supervisors(full=True)

    def is_healthy(self, supervisor_id: str) -> bool:
        """Check whether a supervisor is in a healthy state.

        Args:
            supervisor_id: The supervisor identifier.
        """
        status = self.get_status(supervisor_id)
        return status.healthy

    def wait_for_healthy(
        self,
        supervisor_id: str,
        poll_interval: float = 5.0,
        max_attempts: int = 60,
    ) -> SupervisorStatus:
        """Poll until the supervisor reports healthy.

        Args:
            supervisor_id: The supervisor identifier.
            poll_interval: Seconds between polls.
            max_attempts: Maximum number of poll attempts.

        Returns:
            The final :class:`SupervisorStatus`.

        Raises:
            TimeoutError: If the supervisor doesn't become healthy
                within ``max_attempts * poll_interval`` seconds.
        """
        for attempt in range(1, max_attempts + 1):
            status = self.get_status(supervisor_id)
            if status.healthy:
                logger.info("Supervisor %s is healthy (attempt %d)", supervisor_id, attempt)
                return status
            logger.debug(
                "Supervisor %s not yet healthy (state=%s, attempt %d/%d)",
                supervisor_id, status.detailed_state, attempt, max_attempts,
            )
            time.sleep(poll_interval)

        raise TimeoutError(
            f"Supervisor {supervisor_id} did not become healthy after {max_attempts} attempts"
        )

    # ------------------------------------------------------------------
    # Lifecycle operations
    # ------------------------------------------------------------------

    def suspend(self, supervisor_id: str) -> Any:
        """Suspend a supervisor (preserves committed offsets).

        Args:
            supervisor_id: The supervisor identifier.
        """
        return self._client.suspend_supervisor(supervisor_id)

    def resume(self, supervisor_id: str) -> Any:
        """Resume a suspended supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        return self._client.resume_supervisor(supervisor_id)

    def hard_reset(self, supervisor_id: str) -> Any:
        """Hard-reset a supervisor (clears checkpoints).

        Warning:
            This may cause data duplication or loss.

        Args:
            supervisor_id: The supervisor identifier.
        """
        return self._client.reset_supervisor(supervisor_id)

    def terminate(self, supervisor_id: str) -> Any:
        """Permanently terminate a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        return self._client.terminate_supervisor(supervisor_id)

    def reset_offsets(
        self,
        supervisor_id: str,
        request: ResetOffsetsRequest,
    ) -> Any:
        """Reset offsets for specific partitions.

        Args:
            supervisor_id: The supervisor identifier.
            request: The offset reset request.
        """
        return self._client.reset_offsets(
            supervisor_id=supervisor_id,
            supervisor_type=request.supervisor_type,
            stream=request.stream,
            partition_offset_map=request.partition_offset_map,
        )

    # ------------------------------------------------------------------
    # Bulk operations
    # ------------------------------------------------------------------

    def resume_all(self) -> Any:
        """Resume all suspended supervisors."""
        return self._client.resume_all_supervisors()

    def suspend_all(self) -> Any:
        """Suspend all running supervisors."""
        return self._client.suspend_all_supervisors()

    def terminate_all(self) -> Any:
        """Terminate all supervisors."""
        return self._client.terminate_all_supervisors()
