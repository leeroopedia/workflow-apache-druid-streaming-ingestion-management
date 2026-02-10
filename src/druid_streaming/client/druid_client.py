"""
Low-level HTTP client for the Apache Druid Overlord REST API.

Wraps ``requests.Session`` with base-URL handling, retries, and
JSON request/response serialization.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter, Retry

logger = logging.getLogger(__name__)

_DEFAULT_TIMEOUT = 30  # seconds


class DruidClient:
    """Thin HTTP wrapper around the Druid Overlord REST API.

    Args:
        router_url: Base URL of the Druid Router or Overlord
            (e.g. ``http://localhost:8888``).
        timeout: Default request timeout in seconds.
        auth: Optional ``(username, password)`` tuple for basic auth.
    """

    def __init__(
        self,
        router_url: str = "http://localhost:8888",
        timeout: int = _DEFAULT_TIMEOUT,
        auth: Optional[tuple[str, str]] = None,
    ) -> None:
        self.base_url = router_url.rstrip("/")
        self.timeout = timeout

        self._session = requests.Session()
        if auth:
            self._session.auth = auth
        self._session.headers.update({
            "Content-Type": "application/json",
            "Accept": "application/json",
        })

        retry = Retry(total=3, backoff_factor=0.5, status_forcelist=[502, 503, 504])
        adapter = HTTPAdapter(max_retries=retry)
        self._session.mount("http://", adapter)
        self._session.mount("https://", adapter)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _encode_path(segment: str) -> str:
        """URL-encode special characters in path segments."""
        return quote(segment, safe="")

    def _url(self, path: str) -> str:
        return f"{self.base_url}{path}"

    def _get(self, path: str, **kwargs: Any) -> Any:
        kwargs.setdefault("timeout", self.timeout)
        resp = self._session.get(self._url(path), **kwargs)
        resp.raise_for_status()
        return resp.json()

    def _post(self, path: str, json: Any = None, **kwargs: Any) -> Any:
        kwargs.setdefault("timeout", self.timeout)
        resp = self._session.post(self._url(path), json=json, **kwargs)
        resp.raise_for_status()
        try:
            return resp.json()
        except requests.exceptions.JSONDecodeError:
            return resp.text

    def _post_raw(self, path: str, data: Any = None, **kwargs: Any) -> Any:
        """POST with a raw string body (not JSON)."""
        kwargs.setdefault("timeout", self.timeout)
        resp = self._session.post(self._url(path), data=data, **kwargs)
        resp.raise_for_status()
        try:
            return resp.json()
        except requests.exceptions.JSONDecodeError:
            return resp.text

    # ------------------------------------------------------------------
    # Supervisor CRUD
    # ------------------------------------------------------------------

    def list_supervisors(self, full: bool = True) -> List[Dict[str, Any]]:
        """List all supervisors.

        Args:
            full: If True, include full spec in response.
        """
        path = "/druid/indexer/v1/supervisor"
        if full:
            path += "?full"
        return self._get(path)

    def submit_supervisor(self, spec: Dict[str, Any]) -> Dict[str, Any]:
        """Submit a new supervisor spec.

        Args:
            spec: Complete supervisor spec dictionary.

        Returns:
            Response from the Overlord including the supervisor ID.
        """
        logger.info("Submitting supervisor spec for datasource: %s",
                     spec.get("spec", {}).get("dataSchema", {}).get("dataSource", "unknown"))
        return self._post("/druid/indexer/v1/supervisor", json=spec)

    def get_supervisor_status(self, supervisor_id: str) -> Dict[str, Any]:
        """Get the current status of a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        return self._get(f"/druid/indexer/v1/supervisor/{encoded}/status")

    def get_supervisor_stats(self, supervisor_id: str) -> Dict[str, Any]:
        """Get per-task ingestion statistics for a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        return self._get(f"/druid/indexer/v1/supervisor/{encoded}/stats")

    def get_supervisor_history(
        self, supervisor_id: str, count: int = 100
    ) -> List[Dict[str, Any]]:
        """Get spec version history for a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
            count: Maximum number of history entries to return.
        """
        encoded = self._encode_path(supervisor_id)
        return self._get(f"/druid/indexer/v1/supervisor/{encoded}/history?count={count}")

    # ------------------------------------------------------------------
    # Lifecycle operations
    # ------------------------------------------------------------------

    def suspend_supervisor(self, supervisor_id: str) -> Any:
        """Suspend a running supervisor (preserves offsets).

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        logger.info("Suspending supervisor: %s", supervisor_id)
        return self._post(f"/druid/indexer/v1/supervisor/{encoded}/suspend", json={})

    def resume_supervisor(self, supervisor_id: str) -> Any:
        """Resume a suspended supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        logger.info("Resuming supervisor: %s", supervisor_id)
        return self._post(f"/druid/indexer/v1/supervisor/{encoded}/resume", json={})

    def reset_supervisor(self, supervisor_id: str) -> Any:
        """Hard-reset a supervisor (clears checkpoints).

        Warning:
            This may cause data duplication or loss.

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        logger.warning("Hard-resetting supervisor: %s — this may cause data duplication", supervisor_id)
        return self._post_raw(f"/druid/indexer/v1/supervisor/{encoded}/reset", data="")

    def terminate_supervisor(self, supervisor_id: str) -> Any:
        """Permanently terminate a supervisor.

        Args:
            supervisor_id: The supervisor identifier.
        """
        encoded = self._encode_path(supervisor_id)
        logger.info("Terminating supervisor: %s", supervisor_id)
        return self._post(f"/druid/indexer/v1/supervisor/{encoded}/terminate", json={})

    def reset_offsets(
        self,
        supervisor_id: str,
        supervisor_type: str,
        stream: str,
        partition_offset_map: Dict[str, int],
    ) -> Any:
        """Reset offsets/sequence numbers for specific partitions.

        Args:
            supervisor_id: The supervisor identifier.
            supervisor_type: ``"kafka"`` or ``"kinesis"``.
            stream: Kafka topic or Kinesis stream name.
            partition_offset_map: Mapping of partition ID → desired offset.
        """
        encoded = self._encode_path(supervisor_id)
        body = {
            "type": supervisor_type,
            "partitions": {
                "type": "end",
                "stream": stream,
                "partitionOffsetMap": {
                    str(k): int(v) for k, v in partition_offset_map.items()
                },
            },
        }
        logger.info("Resetting offsets for supervisor %s: %s", supervisor_id, partition_offset_map)
        return self._post(f"/druid/indexer/v1/supervisor/{encoded}/resetOffsets", json=body)

    # ------------------------------------------------------------------
    # Bulk operations
    # ------------------------------------------------------------------

    def resume_all_supervisors(self) -> Any:
        """Resume all suspended supervisors."""
        logger.info("Resuming all supervisors")
        return self._post("/druid/indexer/v1/supervisor/resumeAll", json={})

    def suspend_all_supervisors(self) -> Any:
        """Suspend all running supervisors."""
        logger.info("Suspending all supervisors")
        return self._post("/druid/indexer/v1/supervisor/suspendAll", json={})

    def terminate_all_supervisors(self) -> Any:
        """Terminate all supervisors."""
        logger.warning("Terminating ALL supervisors")
        return self._post("/druid/indexer/v1/supervisor/terminateAll", json={})

    # ------------------------------------------------------------------
    # Sampler
    # ------------------------------------------------------------------

    def post_sampler(
        self, sample_spec: Dict[str, Any], stage: str = "connect"
    ) -> Dict[str, Any]:
        """Submit a sample request to the Druid sampler.

        Args:
            sample_spec: Sampler specification dictionary.
            stage: Sampler stage identifier (e.g. ``"connect"``, ``"parser"``).
        """
        return self._post(f"/druid/indexer/v1/sampler?for={stage}", json=sample_spec)

    # ------------------------------------------------------------------
    # Cleanup
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self._session.close()

    def __enter__(self) -> DruidClient:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
