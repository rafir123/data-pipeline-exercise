
import json
import logging
import time
from typing import Any, Iterable

from confluent_kafka import KafkaException, Producer

from .settings import SETTINGS, Settings


logger = logging.getLogger(__name__)


class KafkaPublishError(RuntimeError):
    """Raised when network events cannot be delivered to Kafka."""


class KafkaPublisher:
    """Publishes enriched network observations to Kafka."""

    def __init__(self, settings: Settings = SETTINGS) -> None:
        self._topic = settings.network_events_topic
        self._delivery_timeout = (
            settings.kafka_delivery_timeout_seconds
        )

        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "client.id": "sdwan-dagster-publisher",
            "acks": "all",
            "enable.idempotence": True,
            "delivery.timeout.ms": self._delivery_timeout * 1000,
            "linger.ms": 10,
            "compression.type": "lz4",
        })

    def publish_events(
        self,
        events: Iterable[dict[str, Any]],
    ) -> int:
        """Publish a batch and return the confirmed delivery count."""
        if len(self._producer) != 0:
            raise KafkaPublishError(
                "Producer contains unresolved messages "
                "from a previous batch"
            )

        # Validate and serialize the complete batch before publishing.
        messages: list[tuple[bytes, bytes]] = []

        for event in events:
            serial = event.get("serialNumber")

            if not isinstance(serial, str) or not serial.strip():
                raise KafkaPublishError(
                    "Cannot publish event without a valid serialNumber"
                )

            try:
                payload = json.dumps(
                    event,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode("utf-8")

            except (TypeError, ValueError) as exc:
                raise KafkaPublishError(
                    f"Unable to serialize event for device {serial}"
                ) from exc

            messages.append((serial.encode("utf-8"), payload))

        if not messages:
            return 0

        delivered = 0
        failed = 0
        queued = 0
        first_error: str | None = None

        def on_delivery(error, message) -> None:
            nonlocal delivered, failed, first_error

            if error is not None:
                failed += 1

                if first_error is None:
                    first_error = str(error)

                logger.error(
                    "Kafka delivery failed for key %r: %s",
                    message.key(),
                    error,
                )
            else:
                delivered += 1

        deadline = time.monotonic() + self._delivery_timeout
        enqueue_error: Exception | None = None

        try:
            for key, payload in messages:
                while True:
                    remaining = deadline - time.monotonic()

                    if remaining <= 0:
                        raise KafkaPublishError(
                            "Kafka batch publishing deadline exceeded"
                        )

                    try:
                        self._producer.produce(
                            topic=self._topic,
                            key=key,
                            value=payload,
                            on_delivery=on_delivery,
                        )

                        queued += 1
                        break

                    except BufferError:
                        # Allow delivery callbacks to free queue space.
                        self._producer.poll(min(0.1, remaining))

                self._producer.poll(0)

        except (KafkaException, KafkaPublishError) as exc:
            enqueue_error = exc

        finally:
            remaining = max(0.0, deadline - time.monotonic())
            pending = self._producer.flush(remaining)

        if (
            enqueue_error is not None
            or failed > 0
            or pending > 0
            or delivered != len(messages)
        ):
            raise KafkaPublishError(
                f"Kafka batch incomplete: "
                f"expected={len(messages)}, "
                f"queued={queued}, "
                f"delivered={delivered}, "
                f"failed={failed}, "
                f"pending={pending}, "
                f"first_error={first_error or enqueue_error}"
            ) from enqueue_error

        logger.info(
            "Published %d network events to topic %s",
            delivered,
            self._topic,
        )

        return delivered
