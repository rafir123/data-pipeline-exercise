
import unittest
from copy import deepcopy

from sdwan_orchestration.enrichment import (
    EnrichmentError,
    build_inventory_index,
    enrich_edge,
    enrich_links,
    enrich_snapshot,
)


class TestEnrichment(unittest.TestCase):

    def setUp(self) -> None:
        self.observed_at = "2026-01-01T12:00:00Z"
        self.vendor_host = "host_1"

        self.company_device = {
            "serialNumber": "EDGE-001",
            "companyId": "COMP-001",
            "companyName": "Example Company",
            "siteId": "SITE-001",
            "siteName": "New York Office",
            "city": "New York",
            "region": "NY",
            "utcOffsetHours": -5,
            "managementStatus": "Managed",
            "serviceTier": "Premium",
            "links": [
                {
                    "interface": "GE1",
                    "circuitId": "CKT-001",
                    "carrier": "Example Carrier",
                    "displayName": "Primary Circuit",
                }
            ],
        }

        self.vendor_edge = {
            "id": 1001,
            "serialNumber": "EDGE-001",
            "name": "Example Edge",
            "modelNumber": "EDGE-620",
            "edgeState": "CONNECTED",
            "edgeStateTime": self.observed_at,
            "lastContact": self.observed_at,
            "links": [
                {
                    "id": 2001,
                    "interface": "GE1",
                    "displayName": "WAN 1",
                    "state": "STABLE",
                    "ipAddress": "192.0.2.10",
                }
            ],
        }

        self.inventory = build_inventory_index(
            [self.company_device]
        )

    def _enrich(self, edge: dict) -> dict:
        return enrich_edge(
            edge=edge,
            inventory=self.inventory,
            vendor_host=self.vendor_host,
            observed_at=self.observed_at,
        )

    def _snapshot(self, edges: list[dict]) -> dict:
        return {
            "host": self.vendor_host,
            "observedAt": self.observed_at,
            "edges": edges,
        }

    def test_build_inventory_index(self) -> None:
        second_device = {
            "serialNumber": "EDGE-002",
            "companyName": "Second Company",
        }

        result = build_inventory_index([
            self.company_device,
            second_device,
        ])

        self.assertEqual(len(result), 2)
        self.assertEqual(
            result["EDGE-001"], self.company_device
        )
        self.assertEqual(
            result["EDGE-002"], second_device
        )

    def test_empty_inventory_returns_empty_index(self) -> None:
        self.assertEqual(build_inventory_index([]), {})

    def test_duplicate_inventory_serial_is_rejected(self) -> None:
        with self.assertRaisesRegex(
            EnrichmentError, "Duplicate serial number"
        ):
            build_inventory_index([
                self.company_device,
                deepcopy(self.company_device),
            ])

    def test_invalid_inventory_serial_is_rejected(self) -> None:
        for serial in (None, "", " ", 123):
            with self.subTest(serial=serial):
                device = deepcopy(self.company_device)
                device["serialNumber"] = serial

                with self.assertRaises(EnrichmentError):
                    build_inventory_index([device])

    def test_matching_device_receives_company_metadata(self) -> None:
        event = self._enrich(self.vendor_edge)

        self.assertTrue(event["inventoryMatched"])

        for field in (
            "companyId",
            "companyName",
            "siteId",
            "siteName",
            "city",
            "region",
            "utcOffsetHours",
            "managementStatus",
            "serviceTier",
        ):
            with self.subTest(field=field):
                self.assertEqual(
                    event[field],
                    self.company_device[field],
                )

    def test_matching_link_receives_circuit_metadata(self) -> None:
        event = self._enrich(self.vendor_edge)
        link = event["links"][0]

        self.assertTrue(link["inventoryMatched"])
        self.assertEqual(link["interface"], "GE1")
        self.assertEqual(link["circuitId"], "CKT-001")
        self.assertEqual(link["carrier"], "Example Carrier")
        self.assertEqual(
            link["companyDisplayName"],
            "Primary Circuit",
        )

        # Vendor and company display names remain distinct.
        self.assertEqual(link["displayName"], "WAN 1")
        self.assertEqual(link["state"], "STABLE")

    def test_unmatched_device_preserves_observation(self) -> None:
        edge = deepcopy(self.vendor_edge)
        edge["serialNumber"] = "UNKNOWN-EDGE"
        edge["edgeState"] = "OFFLINE"

        event = self._enrich(edge)

        self.assertFalse(event["inventoryMatched"])
        self.assertEqual(
            event["serialNumber"], "UNKNOWN-EDGE"
        )
        self.assertEqual(event["edgeState"], "OFFLINE")

        for field in (
            "companyId",
            "companyName",
            "siteId",
            "siteName",
            "city",
            "region",
            "utcOffsetHours",
            "managementStatus",
            "serviceTier",
        ):
            with self.subTest(field=field):
                self.assertIsNone(event[field])

        self.assertFalse(
            event["links"][0]["inventoryMatched"]
        )
        self.assertIsNone(event["links"][0]["circuitId"])

    def test_unmatched_link_preserves_vendor_state(self) -> None:
        edge = deepcopy(self.vendor_edge)

        edge["links"].append({
            "id": 2002,
            "interface": "GE2",
            "state": "DISCONNECTED",
        })

        event = self._enrich(edge)

        links = {
            link["interface"]: link
            for link in event["links"]
        }

        self.assertTrue(event["inventoryMatched"])
        self.assertTrue(links["GE1"]["inventoryMatched"])
        self.assertFalse(links["GE2"]["inventoryMatched"])

        self.assertEqual(
            links["GE2"]["state"], "DISCONNECTED"
        )
        self.assertIsNone(links["GE2"]["circuitId"])
        self.assertIsNone(links["GE2"]["carrier"])
        self.assertIsNone(
            links["GE2"]["companyDisplayName"]
        )

    def test_company_only_device_is_not_published(self) -> None:
        inventory = build_inventory_index([
            self.company_device,
            {
                "serialNumber": "COMPANY-ONLY-001",
                "companyName": "Example Company",
                "links": [],
            },
        ])

        events = list(
            enrich_snapshot(
                self._snapshot([self.vendor_edge]),
                inventory,
            )
        )

        self.assertEqual(len(events), 1)
        self.assertEqual(
            events[0]["serialNumber"], "EDGE-001"
        )

    def test_company_only_link_is_not_published(self) -> None:
        company_links = deepcopy(
            self.company_device["links"]
        )

        company_links.append({
            "interface": "GE2",
            "circuitId": "CKT-002",
        })

        result = enrich_links(
            vendor_links=self.vendor_edge["links"],
            company_links=company_links,
            serial="EDGE-001",
        )

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["interface"], "GE1")

    def test_offline_edge_preserves_disconnected_links(self) -> None:
        edge = deepcopy(self.vendor_edge)
        edge["edgeState"] = "OFFLINE"
        edge["links"][0]["state"] = "DISCONNECTED"

        event = self._enrich(edge)

        self.assertEqual(event["edgeState"], "OFFLINE")
        self.assertEqual(
            event["links"][0]["state"], "DISCONNECTED"
        )

    def test_never_activated_edge_is_preserved(self) -> None:
        edge = deepcopy(self.vendor_edge)
        edge["edgeState"] = "NEVER_ACTIVATED"
        edge["links"] = []

        event = self._enrich(edge)

        self.assertEqual(
            event["edgeState"], "NEVER_ACTIVATED"
        )
        self.assertEqual(event["links"], [])
        self.assertTrue(event["inventoryMatched"])

    def test_unmanaged_device_is_not_filtered(self) -> None:
        company_device = deepcopy(self.company_device)
        company_device["managementStatus"] = "Unmanaged"

        inventory = build_inventory_index([company_device])

        events = list(
            enrich_snapshot(
                self._snapshot([self.vendor_edge]),
                inventory,
            )
        )

        self.assertEqual(len(events), 1)
        self.assertEqual(
            events[0]["managementStatus"], "Unmanaged"
        )

    def test_invalid_edge_state_is_rejected(self) -> None:
        for state in (None, "UNKNOWN", "", 123):
            with self.subTest(state=state):
                edge = deepcopy(self.vendor_edge)
                edge["edgeState"] = state

                with self.assertRaisesRegex(
                    EnrichmentError, "Invalid edge state"
                ):
                    self._enrich(edge)

    def test_invalid_link_state_is_rejected(self) -> None:
        edge = deepcopy(self.vendor_edge)
        edge["links"][0]["state"] = "UNKNOWN"

        with self.assertRaisesRegex(
            EnrichmentError, "Invalid link state"
        ):
            self._enrich(edge)

    def test_duplicate_vendor_interface_is_rejected(self) -> None:
        edge = deepcopy(self.vendor_edge)
        edge["links"].append(
            deepcopy(edge["links"][0])
        )

        with self.assertRaisesRegex(
            EnrichmentError, "Duplicate interface"
        ):
            self._enrich(edge)

    def test_duplicate_company_interface_is_rejected(self) -> None:
        company_links = deepcopy(
            self.company_device["links"]
        )

        company_links.append(
            deepcopy(company_links[0])
        )

        with self.assertRaisesRegex(
            EnrichmentError, "Duplicate interface"
        ):
            enrich_links(
                vendor_links=self.vendor_edge["links"],
                company_links=company_links,
                serial="EDGE-001",
            )

    def test_missing_vendor_serial_is_rejected(self) -> None:
        edge = deepcopy(self.vendor_edge)
        del edge["serialNumber"]

        with self.assertRaisesRegex(
            EnrichmentError, "serialNumber"
        ):
            self._enrich(edge)

    def test_duplicate_vendor_serial_is_rejected(self) -> None:
        snapshot = self._snapshot([
            self.vendor_edge,
            deepcopy(self.vendor_edge),
        ])

        with self.assertRaisesRegex(
            EnrichmentError, "Duplicate serial"
        ):
            list(enrich_snapshot(snapshot, self.inventory))

    def test_invalid_timestamp_is_rejected(self) -> None:
        invalid_timestamps = [
            "not-a-timestamp",
            "2026-01-01T12:00:00",
            "",
            None,
        ]

        for timestamp in invalid_timestamps:
            with self.subTest(timestamp=timestamp):
                snapshot = self._snapshot(
                    [self.vendor_edge]
                )
                snapshot["observedAt"] = timestamp

                with self.assertRaises(EnrichmentError):
                    list(
                        enrich_snapshot(
                            snapshot, self.inventory
                        )
                    )

    def test_valid_timezone_offset_is_accepted(self) -> None:
        snapshot = self._snapshot([self.vendor_edge])
        snapshot["observedAt"] = (
            "2026-01-01T07:00:00-05:00"
        )

        events = list(
            enrich_snapshot(snapshot, self.inventory)
        )

        self.assertEqual(
            events[0]["observedAt"],
            snapshot["observedAt"],
        )

    def test_event_contains_required_schema_fields(self) -> None:
        events = list(
            enrich_snapshot(
                self._snapshot([self.vendor_edge]),
                self.inventory,
            )
        )

        event = events[0]

        self.assertEqual(event["schemaVersion"], 1)
        self.assertEqual(
            event["vendorHost"], self.vendor_host
        )
        self.assertEqual(
            event["observedAt"], self.observed_at
        )
        self.assertEqual(
            event["serialNumber"], "EDGE-001"
        )
        self.assertEqual(event["edgeState"], "CONNECTED")
        self.assertIsInstance(event["links"], list)

    def test_original_vendor_fields_are_preserved(self) -> None:
        event = self._enrich(self.vendor_edge)

        for field, value in self.vendor_edge.items():
            if field != "links":
                with self.subTest(field=field):
                    self.assertEqual(event[field], value)

        for field, value in self.vendor_edge["links"][0].items():
            with self.subTest(field=field):
                self.assertEqual(
                    event["links"][0][field], value
                )

    def test_enrichment_does_not_mutate_inputs(self) -> None:
        original_edge = deepcopy(self.vendor_edge)
        original_inventory = deepcopy(self.inventory)

        self._enrich(self.vendor_edge)

        self.assertEqual(self.vendor_edge, original_edge)
        self.assertEqual(
            self.inventory, original_inventory
        )

    def test_empty_snapshot_returns_no_events(self) -> None:
        events = list(
            enrich_snapshot(
                self._snapshot([]),
                self.inventory,
            )
        )

        self.assertEqual(events, [])


if __name__ == "__main__":
    unittest.main()
