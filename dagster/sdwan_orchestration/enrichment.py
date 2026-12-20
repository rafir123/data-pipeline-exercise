
import logging
from datetime import datetime
from typing import Any, Iterator


logger = logging.getLogger(__name__)

Record = dict[str, Any]
InventoryIndex = dict[str, Record]

EDGE_STATES = frozenset({
    "CONNECTED",
    "OFFLINE",
    "NEVER_ACTIVATED",
})

LINK_STATES = frozenset({
    "STABLE",
    "DISCONNECTED",
})

COMPANY_FIELDS = (
    "companyId",
    "companyName",
    "siteId",
    "siteName",
    "city",
    "region",
    "utcOffsetHours",
    "managementStatus",
    "serviceTier",
)


class EnrichmentError(ValueError):
    """Raised when input data cannot be enriched safely."""


def _required_string(
    record: Record,
    field: str,
    context: str,
) -> str:
    value = record.get(field)

    if not isinstance(value, str) or not value.strip():
        raise EnrichmentError(
            f"Missing or invalid {field} in {context}"
        )

    return value


def _validate_timestamp(value: str) -> None:
    try:
        timestamp = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            raise ValueError("Timestamp must include a timezone")

    except ValueError as exc:
        raise EnrichmentError(
            f"Invalid observation timestamp: {value}"
        ) from exc


def build_inventory_index(
    devices: list[Record],
) -> InventoryIndex:
    """Index company inventory by device serial number."""
    inventory: InventoryIndex = {}

    for device in devices:
        serial = _required_string(
            device, "serialNumber", "company inventory"
        )

        if serial in inventory:
            raise EnrichmentError(
                f"Duplicate serial number in inventory: {serial}"
            )

        inventory[serial] = device

    return inventory


def _index_links(
    links: Any,
    context: str,
) -> dict[str, Record]:
    """Index links by interface within a single device."""
    if not isinstance(links, list):
        raise EnrichmentError(
            f"Missing or invalid links in {context}"
        )

    indexed: dict[str, Record] = {}

    for link in links:
        if not isinstance(link, dict):
            raise EnrichmentError(
                f"Invalid link entry in {context}"
            )

        interface = _required_string(
            link, "interface", context
        )

        if interface in indexed:
            raise EnrichmentError(
                f"Duplicate interface {interface} in {context}"
            )

        indexed[interface] = link

    return indexed


def enrich_links(
    vendor_links: list[Record],
    company_links: list[Record],
    serial: str,
) -> list[Record]:
    """Enrich observed WAN links with company circuit metadata."""
    vendor_index = _index_links(
        vendor_links, f"vendor device {serial}"
    )

    company_index = _index_links(
        company_links, f"company device {serial}"
    )

    enriched: list[Record] = []

    for interface, vendor_link in vendor_index.items():
        state = vendor_link.get("state")

        if not isinstance(state, str) or state not in LINK_STATES:
            raise EnrichmentError(
                f"Invalid link state for {serial}/{interface}: {state}"
            )

        company_link = company_index.get(interface)

        enriched.append({
            **vendor_link,
            "inventoryMatched": company_link is not None,
            "circuitId": (
                company_link.get("circuitId")
                if company_link is not None
                else None
            ),
            "carrier": (
                company_link.get("carrier")
                if company_link is not None
                else None
            ),
            "companyDisplayName": (
                company_link.get("displayName")
                if company_link is not None
                else None
            ),
        })

    return enriched


def enrich_edge(
    edge: Record,
    inventory: InventoryIndex,
    vendor_host: str,
    observed_at: str,
) -> Record:
    """Build an enriched network event for one observed edge."""
    serial = _required_string(
        edge, "serialNumber", f"vendor host {vendor_host}"
    )

    edge_state = edge.get("edgeState")

    if (
        not isinstance(edge_state, str)
        or edge_state not in EDGE_STATES
    ):
        raise EnrichmentError(
            f"Invalid edge state for {serial}: {edge_state}"
        )

    company_device = inventory.get(serial)
    company_data = (
        company_device if company_device is not None else {}
    )

    if company_device is None:
        logger.warning(
            "No company inventory match for device %s on %s",
            serial,
            vendor_host,
        )

    company_metadata = {
        field: company_data.get(field)
        for field in COMPANY_FIELDS
    }

    links = enrich_links(
        vendor_links=edge.get("links"),
        company_links=company_data.get("links", []),
        serial=serial,
    )

    return {
        **edge,
        **company_metadata,
        "schemaVersion": 1,
        "vendorHost": vendor_host,
        "observedAt": observed_at,
        "inventoryMatched": company_device is not None,
        "links": links,
    }


def enrich_snapshot(
    snapshot: Record,
    inventory: InventoryIndex,
) -> Iterator[Record]:
    """Yield enriched events for every edge in a vendor snapshot."""
    vendor_host = _required_string(
        snapshot, "host", "vendor snapshot"
    )

    observed_at = _required_string(
        snapshot, "observedAt", f"snapshot from {vendor_host}"
    )

    _validate_timestamp(observed_at)

    edges = snapshot.get("edges")

    if not isinstance(edges, list):
        raise EnrichmentError(
            f"Invalid edge collection from {vendor_host}"
        )

    seen_serials: set[str] = set()

    for edge in edges:
        if not isinstance(edge, dict):
            raise EnrichmentError(
                f"Invalid edge entry from {vendor_host}"
            )

        serial = _required_string(
            edge, "serialNumber", vendor_host
        )

        if serial in seen_serials:
            raise EnrichmentError(
                f"Duplicate serial {serial} in snapshot from {vendor_host}"
            )

        seen_serials.add(serial)

        yield enrich_edge(
            edge=edge,
            inventory=inventory,
            vendor_host=vendor_host,
            observed_at=observed_at,
        )
