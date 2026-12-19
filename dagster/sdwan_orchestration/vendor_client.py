
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Any, Iterator

import requests

from .settings import SETTINGS, Settings


logger = logging.getLogger(__name__)


class VendorApiError(RuntimeError):
    """Raised when an API request fails or returns an invalid response."""


@dataclass(frozen=True)
class VendorHost:
    host: str
    devices_path: str


@dataclass(frozen=True)
class HostFetchResult:
    host: str
    snapshot: dict[str, Any] | None = None
    error: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.snapshot is not None and self.error is None


class VendorClient:
    """HTTP client for vendor device state and company inventory."""

    def __init__(self, settings: Settings = SETTINGS) -> None:
        self._base_url = settings.vendor_api_base
        self._timeout = (
            settings.http_connect_timeout_seconds,
            settings.http_read_timeout_seconds,
        )
        self._max_workers = settings.vendor_max_workers

    def _get_json(self, path: str) -> Any:
        url = f"{self._base_url}{path}"

        try:
            response = requests.get(url, timeout=self._timeout)
            response.raise_for_status()
            return response.json()

        except requests.RequestException as exc:
            raise VendorApiError(
                f"Request failed for {path}: {exc}"
            ) from exc

        except ValueError as exc:
            raise VendorApiError(
                f"Invalid JSON response from {path}"
            ) from exc

    def get_hosts(self) -> list[VendorHost]:
        """Discover the available vendor hosts."""
        payload = self._get_json("/vendor/hosts")

        if not isinstance(payload, list) or not payload:
            raise VendorApiError(
                "Vendor host catalog must be a non-empty list"
            )

        hosts: list[VendorHost] = []
        seen_hosts: set[str] = set()

        for entry in payload:
            if not isinstance(entry, dict):
                raise VendorApiError("Invalid vendor host entry")

            host = entry.get("host")
            devices_path = entry.get("devicesPath")

            if (
                not isinstance(host, str)
                or not host.strip()
                or not isinstance(devices_path, str)
                or not devices_path.startswith("/vendor/")
            ):
                raise VendorApiError(
                    "Vendor host entry is missing valid host or devicesPath"
                )

            if host in seen_hosts:
                raise VendorApiError(
                    f"Duplicate host in vendor catalog: {host}"
                )

            hosts.append(
                VendorHost(
                    host=host,
                    devices_path=devices_path,
                )
            )
            seen_hosts.add(host)

        logger.info("Discovered %d vendor hosts", len(hosts))

        return hosts

    def get_inventory(self) -> list[dict[str, Any]]:
        """Retrieve company inventory for device enrichment."""
        payload = self._get_json("/company/inventory")

        if not isinstance(payload, dict):
            raise VendorApiError("Invalid company inventory response")

        devices = payload.get("devices")

        if not isinstance(devices, list):
            raise VendorApiError(
                "Company inventory response is missing devices"
            )

        if any(not isinstance(device, dict) for device in devices):
            raise VendorApiError(
                "Company inventory contains an invalid device entry"
            )

        logger.info("Retrieved %d company inventory rows", len(devices))

        return devices

    def get_host_snapshot(
        self, host: VendorHost
    ) -> dict[str, Any]:
        """Retrieve and validate a single vendor host snapshot."""
        payload = self._get_json(host.devices_path)

        if not isinstance(payload, dict):
            raise VendorApiError(
                f"Invalid snapshot response from {host.host}"
            )

        if payload.get("host") != host.host:
            raise VendorApiError(
                f"Snapshot host does not match requested host {host.host}"
            )

        observed_at = payload.get("observedAt")
        edges = payload.get("edges")

        if not isinstance(observed_at, str) or not observed_at:
            raise VendorApiError(
                f"Missing observedAt timestamp for {host.host}"
            )

        if not isinstance(edges, list):
            raise VendorApiError(
                f"Missing or invalid edges for {host.host}"
            )

        if any(not isinstance(edge, dict) for edge in edges):
            raise VendorApiError(
                f"Invalid edge entry in snapshot from {host.host}"
            )

        return payload

    def iter_host_snapshots(
        self, hosts: list[VendorHost]
    ) -> Iterator[HostFetchResult]:
        """Fetch hosts concurrently and yield results as they complete."""
        if not hosts:
            return

        worker_count = min(self._max_workers, len(hosts))

        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            futures = {
                executor.submit(self.get_host_snapshot, host): host
                for host in hosts
            }

            for future in as_completed(futures):
                host = futures[future]

                try:
                    snapshot = future.result()

                except VendorApiError as exc:
                    logger.warning(
                        "Failed to retrieve snapshot from %s: %s",
                        host.host,
                        exc,
                    )

                    yield HostFetchResult(
                        host=host.host,
                        error=str(exc),
                    )

                else:
                    logger.info(
                        "Retrieved %d edges from %s",
                        len(snapshot["edges"]),
                        host.host,
                    )

                    yield HostFetchResult(
                        host=host.host,
                        snapshot=snapshot,
                    )
