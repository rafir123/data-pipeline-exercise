
import threading
import unittest
from unittest.mock import Mock, patch

import requests

from sdwan_orchestration.settings import Settings
from sdwan_orchestration.vendor_client import (
    VendorApiError,
    VendorClient,
    VendorHost,
)


class TestVendorClient(unittest.TestCase):

    def setUp(self) -> None:
        settings = Settings()
        settings.vendor_api_base = "http://vendor-api:8080"
        settings.http_connect_timeout_seconds = 5
        settings.http_read_timeout_seconds = 210
        settings.vendor_max_workers = 3

        self.client = VendorClient(settings)

        self.hosts = [
            VendorHost(
                host=f"host_{i}",
                devices_path=f"/vendor/host_{i}/devices",
            )
            for i in range(1, 4)
        ]

    @staticmethod
    def _snapshot(host: str) -> dict:
        return {
            "host": host,
            "observedAt": "2026-01-01T12:00:00Z",
            "edges": [
                {
                    "serialNumber": f"EDGE-{host}",
                    "edgeState": "CONNECTED",
                    "links": [],
                }
            ],
        }

    @patch("sdwan_orchestration.vendor_client.requests.get")
    def test_get_hosts_returns_discovered_hosts(
        self, mock_get: Mock
    ) -> None:
        mock_get.return_value.json.return_value = [
            {
                "host": host.host,
                "devicesPath": host.devices_path,
            }
            for host in self.hosts
        ]

        result = self.client.get_hosts()

        self.assertEqual(result, self.hosts)

        mock_get.assert_called_once_with(
            "http://vendor-api:8080/vendor/hosts",
            timeout=(5, 210),
        )

        mock_get.return_value.raise_for_status.assert_called_once()

    @patch.object(VendorClient, "_get_json")
    def test_get_hosts_rejects_empty_catalog(
        self, mock_get_json: Mock
    ) -> None:
        mock_get_json.return_value = []

        with self.assertRaises(VendorApiError):
            self.client.get_hosts()

    @patch.object(VendorClient, "_get_json")
    def test_get_hosts_rejects_invalid_entry(
        self, mock_get_json: Mock
    ) -> None:
        mock_get_json.return_value = [
            {"host": "host_1"}
        ]

        with self.assertRaises(VendorApiError):
            self.client.get_hosts()

    @patch.object(VendorClient, "_get_json")
    def test_get_hosts_rejects_duplicate_hosts(
        self, mock_get_json: Mock
    ) -> None:
        entry = {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
        }

        mock_get_json.return_value = [entry, entry.copy()]

        with self.assertRaisesRegex(
            VendorApiError, "Duplicate host"
        ):
            self.client.get_hosts()

    @patch.object(VendorClient, "_get_json")
    def test_get_inventory_returns_devices(
        self, mock_get_json: Mock
    ) -> None:
        devices = [
            {
                "serialNumber": "EDGE-001",
                "companyName": "Example Company",
            }
        ]

        mock_get_json.return_value = {
            "observedAt": "2026-01-01T12:00:00Z",
            "devices": devices,
        }

        result = self.client.get_inventory()

        self.assertEqual(result, devices)

        mock_get_json.assert_called_once_with(
            "/company/inventory"
        )

    @patch.object(VendorClient, "_get_json")
    def test_get_inventory_rejects_invalid_payload(
        self, mock_get_json: Mock
    ) -> None:
        invalid_payloads = [
            [],
            {},
            {"devices": None},
            {"devices": "invalid"},
            {"devices": [None]},
        ]

        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                mock_get_json.return_value = payload

                with self.assertRaises(VendorApiError):
                    self.client.get_inventory()

    @patch.object(VendorClient, "_get_json")
    def test_get_host_snapshot_returns_observations(
        self, mock_get_json: Mock
    ) -> None:
        host = self.hosts[0]
        snapshot = self._snapshot(host.host)

        mock_get_json.return_value = snapshot

        result = self.client.get_host_snapshot(host)

        self.assertEqual(result, snapshot)

        mock_get_json.assert_called_once_with(
            host.devices_path
        )

    @patch.object(VendorClient, "_get_json")
    def test_get_host_snapshot_rejects_wrong_host(
        self, mock_get_json: Mock
    ) -> None:
        mock_get_json.return_value = self._snapshot("host_2")

        with self.assertRaisesRegex(
            VendorApiError, "does not match"
        ):
            self.client.get_host_snapshot(self.hosts[0])

    @patch.object(VendorClient, "_get_json")
    def test_get_host_snapshot_requires_observed_at(
        self, mock_get_json: Mock
    ) -> None:
        snapshot = self._snapshot("host_1")
        del snapshot["observedAt"]

        mock_get_json.return_value = snapshot

        with self.assertRaisesRegex(
            VendorApiError, "observedAt"
        ):
            self.client.get_host_snapshot(self.hosts[0])

    @patch.object(VendorClient, "_get_json")
    def test_get_host_snapshot_rejects_invalid_edges(
        self, mock_get_json: Mock
    ) -> None:
        snapshot = self._snapshot("host_1")
        snapshot["edges"] = None

        mock_get_json.return_value = snapshot

        with self.assertRaises(VendorApiError):
            self.client.get_host_snapshot(self.hosts[0])

    @patch("sdwan_orchestration.vendor_client.requests.get")
    def test_http_error_is_wrapped(
        self, mock_get: Mock
    ) -> None:
        mock_get.return_value.raise_for_status.side_effect = (
            requests.HTTPError("503 Service Unavailable")
        )

        with self.assertRaises(VendorApiError) as raised:
            self.client.get_hosts()

        self.assertIsInstance(
            raised.exception.__cause__,
            requests.HTTPError,
        )

    @patch("sdwan_orchestration.vendor_client.requests.get")
    def test_timeout_is_wrapped(
        self, mock_get: Mock
    ) -> None:
        mock_get.side_effect = requests.Timeout(
            "Request timed out"
        )

        with self.assertRaises(VendorApiError) as raised:
            self.client.get_host_snapshot(self.hosts[0])

        self.assertIsInstance(
            raised.exception.__cause__,
            requests.Timeout,
        )

    @patch("sdwan_orchestration.vendor_client.requests.get")
    def test_invalid_json_is_wrapped(
        self, mock_get: Mock
    ) -> None:
        mock_get.return_value.json.side_effect = (
            requests.exceptions.JSONDecodeError(
                "Invalid JSON", "", 0
            )
        )

        with self.assertRaises(VendorApiError):
            self.client.get_hosts()

    @patch.object(VendorClient, "get_host_snapshot")
    def test_host_requests_execute_concurrently(
        self, mock_fetch: Mock
    ) -> None:
        barrier = threading.Barrier(len(self.hosts))

        def fetch(host: VendorHost) -> dict:
            # All workers must reach this point concurrently.
            barrier.wait(timeout=5)
            return self._snapshot(host.host)

        mock_fetch.side_effect = fetch

        results = list(
            self.client.iter_host_snapshots(self.hosts)
        )

        self.assertEqual(len(results), 3)
        self.assertTrue(
            all(result.succeeded for result in results)
        )

        self.assertEqual(
            {result.host for result in results},
            {host.host for host in self.hosts},
        )

    @patch.object(VendorClient, "get_host_snapshot")
    def test_partial_failure_preserves_successful_hosts(
        self, mock_fetch: Mock
    ) -> None:
        def fetch(host: VendorHost) -> dict:
            if host.host == "host_2":
                raise VendorApiError("Request timed out")

            return self._snapshot(host.host)

        mock_fetch.side_effect = fetch

        results = {
            result.host: result
            for result in self.client.iter_host_snapshots(
                self.hosts
            )
        }

        self.assertEqual(len(results), 3)

        self.assertTrue(results["host_1"].succeeded)
        self.assertFalse(results["host_2"].succeeded)
        self.assertTrue(results["host_3"].succeeded)

        self.assertIsNone(results["host_2"].snapshot)
        self.assertEqual(
            results["host_2"].error,
            "Request timed out",
        )

    @patch.object(VendorClient, "get_host_snapshot")
    def test_all_hosts_fail(
        self, mock_fetch: Mock
    ) -> None:
        mock_fetch.side_effect = VendorApiError(
            "Vendor unavailable"
        )

        results = list(
            self.client.iter_host_snapshots(self.hosts)
        )

        self.assertEqual(len(results), 3)

        for result in results:
            self.assertFalse(result.succeeded)
            self.assertIsNone(result.snapshot)
            self.assertEqual(
                result.error, "Vendor unavailable"
            )

    @patch.object(VendorClient, "get_host_snapshot")
    def test_unexpected_exception_is_not_suppressed(
        self, mock_fetch: Mock
    ) -> None:
        mock_fetch.side_effect = RuntimeError(
            "Unexpected programming error"
        )

        with self.assertRaisesRegex(
            RuntimeError, "Unexpected programming error"
        ):
            list(
                self.client.iter_host_snapshots(self.hosts)
            )

    @patch.object(VendorClient, "get_host_snapshot")
    def test_empty_host_list_returns_no_results(
        self, mock_fetch: Mock
    ) -> None:
        results = list(
            self.client.iter_host_snapshots([])
        )

        self.assertEqual(results, [])
        mock_fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
