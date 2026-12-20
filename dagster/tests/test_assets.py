
import unittest
from copy import deepcopy
from unittest.mock import patch

import dagster as dg

from sdwan_orchestration.assets import (
    company_inventory,
    network_events,
)
from sdwan_orchestration.kafka_publisher import KafkaPublishError
from sdwan_orchestration.vendor_client import (
    HostFetchResult,
    VendorApiError,
    VendorHost,
)


class TestAssets(unittest.TestCase):

    def setUp(self) -> None:
        self.inventory = [
            {
                "serialNumber": "EDGE-001",
                "companyId": "COMP-001",
                "companyName": "Example Company",
                "managementStatus": "Managed",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": "CKT-001",
                        "carrier": "Example Carrier",
                    }
                ],
            },
            {
                "serialNumber": "EDGE-002",
                "companyId": "COMP-001",
                "companyName": "Example Company",
                "managementStatus": "Managed",
                "links": [],
            },
        ]

        self.hosts = [
            VendorHost(
                host="host_1",
                devices_path="/vendor/host_1/devices",
            ),
            VendorHost(
                host="host_2",
                devices_path="/vendor/host_2/devices",
            ),
        ]

        client_patcher = patch(
            "sdwan_orchestration.assets.VendorClient"
        )
        publisher_patcher = patch(
            "sdwan_orchestration.assets.KafkaPublisher"
        )

        self.client_class = client_patcher.start()
        self.publisher_class = publisher_patcher.start()

        self.addCleanup(client_patcher.stop)
        self.addCleanup(publisher_patcher.stop)

        self.client = self.client_class.return_value
        self.publisher = self.publisher_class.return_value

        self.client.get_inventory.return_value = self.inventory
        self.client.get_hosts.return_value = self.hosts

        self.client.iter_host_snapshots.return_value = [
            self._successful_host("host_1", "EDGE-001"),
            self._successful_host("host_2", "EDGE-002"),
        ]

        self.publisher.publish_events.side_effect = (
            lambda events: len(events)
        )

    @staticmethod
    def _edge(serial: str) -> dict:
        return {
            "serialNumber": serial,
            "edgeState": "CONNECTED",
            "links": [],
        }

    def _successful_host(
        self, host: str, serial: str
    ) -> HostFetchResult:
        return HostFetchResult(
            host=host,
            snapshot={
                "host": host,
                "observedAt": "2026-01-01T12:00:00Z",
                "edges": [self._edge(serial)],
            },
        )

    @staticmethod
    def _failed_host(host: str) -> HostFetchResult:
        return HostFetchResult(
            host=host,
            error="Vendor request timed out",
        )

    @staticmethod
    def _metadata(result) -> dict:
        """Normalize Dagster metadata values for assertions."""
        return {
            key: (
                value.value
                if isinstance(value, dg.MetadataValue)
                else value
            )
            for key, value in result.metadata.items()
        }

    def _run_polling(self, inventory=None):
        if inventory is None:
            inventory = self.inventory

        with dg.build_asset_context() as context:
            return network_events(context, inventory)

    def test_inventory_materialization(self) -> None:
        with dg.build_asset_context() as context:
            result = company_inventory(context)

        self.assertEqual(result.value, self.inventory)

        metadata = self._metadata(result)

        self.assertEqual(metadata["device_count"], 2)

        self.client.get_inventory.assert_called_once()
        self.publisher_class.assert_not_called()

    def test_inventory_api_failure(self) -> None:
        self.client.get_inventory.side_effect = (
            VendorApiError("Inventory API unavailable")
        )

        with dg.build_asset_context() as context:
            with self.assertRaisesRegex(
                dg.Failure,
                "Unable to materialize company inventory",
            ):
                company_inventory(context)

    def test_duplicate_inventory_is_rejected(self) -> None:
        self.client.get_inventory.return_value = [
            self.inventory[0],
            deepcopy(self.inventory[0]),
        ]

        with dg.build_asset_context() as context:
            with self.assertRaises(dg.Failure):
                company_inventory(context)

    def test_successful_polling_publishes_all_hosts(
        self,
    ) -> None:
        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["hosts_discovered"], 2)
        self.assertEqual(metadata["hosts_succeeded"], 2)
        self.assertEqual(metadata["hosts_failed"], 0)
        self.assertEqual(metadata["published_events"], 2)
        self.assertEqual(
            metadata["unique_devices_observed"], 2
        )
        self.assertFalse(metadata["partial_success"])

        self.assertEqual(
            metadata["inventory_only_devices"], 0
        )

        self.assertEqual(
            self.publisher.publish_events.call_count, 2
        )

        self.client.iter_host_snapshots.assert_called_once_with(
            self.hosts
        )

        # Polling must reuse the supplied inventory.
        self.client.get_inventory.assert_not_called()

    def test_partial_host_failure_preserves_successful_data(
        self,
    ) -> None:
        self.client.iter_host_snapshots.return_value = [
            self._failed_host("host_1"),
            self._successful_host("host_2", "EDGE-002"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["hosts_succeeded"], 1)
        self.assertEqual(metadata["hosts_failed"], 1)
        self.assertEqual(metadata["published_events"], 1)
        self.assertTrue(metadata["partial_success"])

        self.assertEqual(
            metadata["successful_hosts"], ["host_2"]
        )

        self.assertEqual(
            metadata["failed_hosts"],
            {"host_1": "Vendor request timed out"},
        )

        self.publisher.publish_events.assert_called_once()

        events = (
            self.publisher.publish_events.call_args.args[0]
        )

        self.assertEqual(len(events), 1)
        self.assertEqual(
            events[0]["serialNumber"], "EDGE-002"
        )

    def test_all_hosts_failing_causes_run_failure(
        self,
    ) -> None:
        self.client.iter_host_snapshots.return_value = [
            self._failed_host("host_1"),
            self._failed_host("host_2"),
        ]

        with self.assertRaisesRegex(
            dg.Failure,
            "Network polling failed for all vendor hosts",
        ) as raised:
            self._run_polling()

        metadata = self._metadata(raised.exception)

        self.assertEqual(metadata["published_events"], 0)
        self.assertEqual(len(metadata["failed_hosts"]), 2)

        self.publisher.publish_events.assert_not_called()

    def test_host_discovery_failure(self) -> None:
        self.client.get_hosts.side_effect = VendorApiError(
            "Host discovery unavailable"
        )

        with self.assertRaisesRegex(
            dg.Failure,
            "Unable to initialize network polling",
        ):
            self._run_polling()

        self.publisher_class.assert_not_called()
        self.client.iter_host_snapshots.assert_not_called()

    def test_invalid_host_snapshot_is_skipped(self) -> None:
        invalid_result = self._successful_host(
            "host_1", "EDGE-001"
        )

        invalid_result.snapshot["edges"][0]["edgeState"] = (
            "INVALID"
        )

        self.client.iter_host_snapshots.return_value = [
            invalid_result,
            self._successful_host("host_2", "EDGE-002"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertTrue(metadata["partial_success"])
        self.assertEqual(metadata["hosts_failed"], 1)
        self.assertEqual(metadata["published_events"], 1)

        self.assertIn("host_1", metadata["failed_hosts"])

        self.publisher.publish_events.assert_called_once()

    def test_invalid_snapshot_does_not_publish_partial_batch(
        self,
    ) -> None:
        invalid_result = self._successful_host(
            "host_1", "EDGE-001"
        )

        invalid_result.snapshot["edges"].append({
            "serialNumber": "INVALID-EDGE",
            "edgeState": "UNKNOWN",
            "links": [],
        })

        self.client.iter_host_snapshots.return_value = [
            invalid_result,
            self._successful_host("host_2", "EDGE-002"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["published_events"], 1)

        self.publisher.publish_events.assert_called_once()

        events = (
            self.publisher.publish_events.call_args.args[0]
        )

        self.assertEqual(
            events[0]["serialNumber"], "EDGE-002"
        )

    def test_kafka_failure_causes_run_failure(self) -> None:
        self.publisher.publish_events.side_effect = (
            KafkaPublishError("Broker unavailable")
        )

        with self.assertRaisesRegex(
            dg.Failure, "Kafka publishing failed"
        ) as raised:
            self._run_polling()

        metadata = self._metadata(raised.exception)

        self.assertEqual(
            metadata["failed_host"], "host_1"
        )
        self.assertEqual(
            metadata["confirmed_events_from_previous_hosts"],
            0,
        )

        # Do not attempt another batch with a failed producer.
        self.publisher.publish_events.assert_called_once()

    def test_kafka_failure_preserves_previous_delivery_count(
        self,
    ) -> None:
        self.publisher.publish_events.side_effect = [
            1,
            KafkaPublishError("Second batch failed"),
        ]

        with self.assertRaises(dg.Failure) as raised:
            self._run_polling()

        metadata = self._metadata(raised.exception)

        self.assertEqual(
            metadata["failed_host"], "host_2"
        )
        self.assertEqual(
            metadata["confirmed_events_from_previous_hosts"],
            1,
        )
        self.assertEqual(
            metadata["successful_hosts"], ["host_1"]
        )

    def test_unmatched_vendor_device_is_published(self) -> None:
        self.client.iter_host_snapshots.return_value = [
            self._successful_host("host_1", "UNKNOWN-EDGE"),
            self._successful_host("host_2", "EDGE-002"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["unmatched_devices"], 1)
        self.assertEqual(metadata["published_events"], 2)

        first_batch = (
            self.publisher.publish_events.call_args_list[0]
            .args[0]
        )

        self.assertEqual(
            first_batch[0]["serialNumber"], "UNKNOWN-EDGE"
        )
        self.assertFalse(first_batch[0]["inventoryMatched"])
        self.assertIsNone(first_batch[0]["companyId"])

    def test_unmatched_link_count(self) -> None:
        host_result = self._successful_host(
            "host_1", "EDGE-001"
        )

        host_result.snapshot["edges"][0]["links"] = [
            {
                "interface": "GE1",
                "state": "STABLE",
            },
            {
                "interface": "GE2",
                "state": "DISCONNECTED",
            },
        ]

        self.client.iter_host_snapshots.return_value = [
            host_result,
            self._successful_host("host_2", "EDGE-002"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["unmatched_links"], 1)
        self.assertEqual(metadata["unmatched_devices"], 0)

    def test_company_only_devices_are_counted_not_published(
        self,
    ) -> None:
        inventory = self.inventory + [
            {
                "serialNumber": "COMPANY-ONLY-001",
                "companyName": "Example Company",
                "links": [],
            }
        ]

        result = self._run_polling(inventory)
        metadata = self._metadata(result)

        self.assertEqual(
            metadata["inventory_only_devices"], 1
        )
        self.assertEqual(metadata["published_events"], 2)

        published_serials = {
            event["serialNumber"]
            for call in (
                self.publisher.publish_events.call_args_list
            )
            for event in call.args[0]
        }

        self.assertNotIn(
            "COMPANY-ONLY-001", published_serials
        )

    def test_partial_failure_omits_inventory_only_count(
        self,
    ) -> None:
        self.client.iter_host_snapshots.return_value = [
            self._successful_host("host_1", "EDGE-001"),
            self._failed_host("host_2"),
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertTrue(metadata["partial_success"])

        self.assertNotIn(
            "inventory_only_devices", metadata
        )

    def test_empty_host_snapshot_is_valid(self) -> None:
        empty_result = HostFetchResult(
            host="host_1",
            snapshot={
                "host": "host_1",
                "observedAt": "2026-01-01T12:00:00Z",
                "edges": [],
            },
        )

        self.client.get_hosts.return_value = [
            self.hosts[0]
        ]

        self.client.iter_host_snapshots.return_value = [
            empty_result
        ]

        result = self._run_polling()
        metadata = self._metadata(result)

        self.assertEqual(metadata["hosts_succeeded"], 1)
        self.assertEqual(metadata["published_events"], 0)
        self.assertFalse(metadata["partial_success"])

        self.publisher.publish_events.assert_called_once_with(
            []
        )

    def test_invalid_persisted_inventory_fails_polling(
        self,
    ) -> None:
        invalid_inventory = [
            self.inventory[0],
            deepcopy(self.inventory[0]),
        ]

        with self.assertRaisesRegex(
            dg.Failure,
            "Unable to initialize network polling",
        ):
            self._run_polling(invalid_inventory)

        self.client.get_hosts.assert_not_called()
        self.publisher_class.assert_not_called()


if __name__ == "__main__":
    unittest.main()
