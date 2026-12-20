
from typing import Any

from dagster import (
    AssetExecutionContext,
    Failure,
    MaterializeResult,
    MetadataValue,
    Output,
    asset,
)

from .enrichment import (
    EnrichmentError,
    build_inventory_index,
    enrich_snapshot,
)
from .kafka_publisher import KafkaPublishError, KafkaPublisher
from .vendor_client import VendorApiError, VendorClient


@asset(
    group_name="sdwan",
    description="Company inventory used to enrich vendor device observations.",
    compute_kind="python",
)
def company_inventory(
    context: AssetExecutionContext,
) -> Output[list[dict[str, Any]]]:
    client = VendorClient()

    try:
        devices = client.get_inventory()

        # Validate inventory before persisting it.
        inventory_index = build_inventory_index(devices)

    except (VendorApiError, EnrichmentError) as exc:
        raise Failure(
            description=f"Unable to materialize company inventory: {exc}"
        ) from exc

    context.log.info(
        f"Retrieved {len(inventory_index)} company inventory records"
    )

    return Output(
        value=devices,
        metadata={
            "device_count": len(inventory_index),
        },
    )


@asset(
    group_name="sdwan",
    description=(
        "Collect vendor device state, enrich it with company inventory, "
        "and publish network observations to Kafka."
    ),
    compute_kind="python",
)
def network_events(
    context: AssetExecutionContext,
    company_inventory: list[dict[str, Any]],
) -> MaterializeResult:
    client = VendorClient()

    try:
        inventory_index = build_inventory_index(company_inventory)
        hosts = client.get_hosts()

    except (VendorApiError, EnrichmentError) as exc:
        raise Failure(
            description=f"Unable to initialize network polling: {exc}"
        ) from exc

    publisher = KafkaPublisher()

    successful_hosts: list[str] = []
    failed_hosts: dict[str, str] = {}

    observed_serials: set[str] = set()

    total_published = 0
    unmatched_devices = 0
    unmatched_links = 0

    context.log.info(
        f"Starting network polling for {len(hosts)} vendor hosts"
    )

    for result in client.iter_host_snapshots(hosts):
        snapshot = result.snapshot

        if not result.succeeded or snapshot is None:
            error = result.error or "Missing host snapshot"
            failed_hosts[result.host] = error

            context.log.warning(
                f"Skipping unavailable host {result.host}: {error}"
            )
            continue

        try:
            # Validate the entire host snapshot before publishing.
            events = list(
                enrich_snapshot(snapshot, inventory_index)
            )

        except EnrichmentError as exc:
            failed_hosts[result.host] = str(exc)

            context.log.error(
                f"Invalid snapshot from {result.host}: {exc}"
            )
            continue

        try:
            published_count = publisher.publish_events(events)

        except KafkaPublishError as exc:
            # A shared Kafka failure may affect every remaining host.
            # Do not reuse a producer with unresolved deliveries.
            raise Failure(
                description=(
                    f"Kafka publishing failed for {result.host}: {exc}"
                ),
                metadata={
                    "failed_host": result.host,
                    "confirmed_events_from_previous_hosts": (
                        total_published
                    ),
                    "successful_hosts": MetadataValue.json(
                        successful_hosts
                    ),
                },
            ) from exc

        successful_hosts.append(result.host)
        total_published += published_count

        for event in events:
            observed_serials.add(event["serialNumber"])

            if not event["inventoryMatched"]:
                unmatched_devices += 1

            unmatched_links += sum(
                1
                for link in event["links"]
                if not link["inventoryMatched"]
            )

        context.log.info(
            f"Published {published_count} network events "
            f"from {result.host}"
        )

    if not successful_hosts:
        raise Failure(
            description="Network polling failed for all vendor hosts",
            metadata={
                "failed_hosts": MetadataValue.json(failed_hosts),
                "published_events": total_published,
            },
        )

    metadata = {
        "hosts_discovered": len(hosts),
        "hosts_succeeded": len(successful_hosts),
        "hosts_failed": len(failed_hosts),
        "successful_hosts": MetadataValue.json(successful_hosts),
        "failed_hosts": MetadataValue.json(failed_hosts),
        "published_events": total_published,
        "unique_devices_observed": len(observed_serials),
        "unmatched_devices": unmatched_devices,
        "unmatched_links": unmatched_links,
        "partial_success": bool(failed_hosts),
    }

    # Inventory coverage is only meaningful when all hosts respond.
    if not failed_hosts:
        inventory_only_serials = (
            set(inventory_index) - observed_serials
        )

        metadata["inventory_only_devices"] = len(
            inventory_only_serials
        )

    if failed_hosts:
        context.log.warning(
            f"Network polling completed with partial success: "
            f"{len(successful_hosts)}/{len(hosts)} hosts succeeded, "
            f"{total_published} events published"
        )
    else:
        context.log.info(
            f"Network polling completed successfully: "
            f"{total_published} events published"
        )

    return MaterializeResult(metadata=metadata)
