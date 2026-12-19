
import json
import unittest
from copy import deepcopy
from unittest.mock import Mock, patch

from confluent_kafka import KafkaException

from sdwan_orchestration.kafka_publisher import (
    KafkaPublishError,
    KafkaPublisher,
)
from sdwan_orchestration.settings import Settings


class TestKafkaPublisher(unittest.TestCase):

    def setUp(self) -> None:
        settings = Settings()
        settings.kafka_bootstrap = "kafka:9093"
        settings.network_events_topic = "network-events"
        settings.kafka_delivery_timeout_seconds = 30

        self.producer_patcher = patch(
            "sdwan_orchestration.kafka_publisher.Producer"
        )

        self.mock_producer_class = (
            self.producer_patcher.start()
        )
        self.addCleanup(self.producer_patcher.stop)

        self.producer = self.mock_producer_class.return_value
        self.producer.__len__.return_value = 0
        self.producer.flush.return_value = 0

        self.pending_deliveries = []

        self.producer.produce.side_effect = self._queue_message
        self.producer.flush.side_effect = self._deliver_messages

        self.publisher = KafkaPublisher(settings)

        self.event = {
            "schemaVersion": 1,
            "serialNumber": "EDGE-001",
            "vendorHost": "host_1",
            "observedAt": "2026-01-01T12:00:00Z",
            "edgeState": "CONNECTED",
            "inventoryMatched": True,
            "companyName": "Example Company",
            "links": [
                {
                    "interface": "GE1",
                    "state": "STABLE",
                    "circuitId": "CKT-001",
                }
            ],
        }

    def _queue_message(self, **kwargs) -> None:
        """Simulate a producer accepting a message."""
        message = Mock()
        message.key.return_value = kwargs["key"]

        self.pending_deliveries.append(
            (kwargs["on_delivery"], message)
        )

    def _deliver_messages(self, timeout: float) -> int:
        """Simulate Kafka acknowledging queued messages."""
        for callback, message in self.pending_deliveries:
            callback(None, message)

        self.pending_deliveries.clear()
        return 0

    def test_producer_configuration(self) -> None:
        config = (
            self.mock_producer_class.call_args.args[0]
        )

        self.assertEqual(
            config["bootstrap.servers"], "kafka:9093"
        )
        self.assertEqual(config["acks"], "all")
        self.assertTrue(config["enable.idempotence"])
        self.assertEqual(
            config["delivery.timeout.ms"], 30000
        )
        self.assertEqual(config["compression.type"], "lz4")

    def test_successful_publish_returns_delivery_count(
        self,
    ) -> None:
        second_event = deepcopy(self.event)
        second_event["serialNumber"] = "EDGE-002"

        count = self.publisher.publish_events([
            self.event,
            second_event,
        ])

        self.assertEqual(count, 2)
        self.assertEqual(self.producer.produce.call_count, 2)
        self.producer.flush.assert_called_once()

    def test_publish_uses_serial_number_as_key(self) -> None:
        self.publisher.publish_events([self.event])

        arguments = self.producer.produce.call_args.kwargs

        self.assertEqual(arguments["key"], b"EDGE-001")
        self.assertEqual(
            arguments["topic"], "network-events"
        )

    def test_publish_serializes_complete_event(self) -> None:
        self.publisher.publish_events([self.event])

        payload = (
            self.producer.produce.call_args.kwargs["value"]
        )

        self.assertIsInstance(payload, bytes)
        self.assertEqual(
            json.loads(payload.decode("utf-8")),
            self.event,
        )

    def test_unicode_metadata_is_preserved(self) -> None:
        event = deepcopy(self.event)
        event["companyName"] = "Example Société"

        self.publisher.publish_events([event])

        payload = (
            self.producer.produce.call_args.kwargs["value"]
        )

        self.assertEqual(
            json.loads(payload.decode("utf-8")),
            event,
        )

    def test_empty_batch_does_not_publish(self) -> None:
        count = self.publisher.publish_events([])

        self.assertEqual(count, 0)
        self.producer.produce.assert_not_called()
        self.producer.flush.assert_not_called()

    def test_invalid_serial_number_is_rejected(self) -> None:
        for serial in (None, "", " ", 123):
            with self.subTest(serial=serial):
                event = deepcopy(self.event)
                event["serialNumber"] = serial

                with self.assertRaises(KafkaPublishError):
                    self.publisher.publish_events([event])

        self.producer.produce.assert_not_called()

    def test_invalid_payload_is_rejected_before_publishing(
        self,
    ) -> None:
        invalid_event = deepcopy(self.event)
        invalid_event["unsupportedField"] = object()

        with self.assertRaises(KafkaPublishError):
            self.publisher.publish_events([
                self.event,
                invalid_event,
            ])

        # The entire batch must serialize successfully
        # before any messages are submitted.
        self.producer.produce.assert_not_called()
        self.producer.flush.assert_not_called()

    def test_non_finite_json_values_are_rejected(self) -> None:
        event = deepcopy(self.event)
        event["invalidNumber"] = float("nan")

        with self.assertRaises(KafkaPublishError):
            self.publisher.publish_events([event])

        self.producer.produce.assert_not_called()

    def test_generator_input_is_supported(self) -> None:
        def events():
            for index in range(3):
                event = deepcopy(self.event)
                event["serialNumber"] = f"EDGE-{index}"
                yield event

        count = self.publisher.publish_events(events())

        self.assertEqual(count, 3)
        self.assertEqual(self.producer.produce.call_count, 3)

    def test_queue_saturation_polls_and_retries(self) -> None:
        attempts = 0

        def produce(**kwargs):
            nonlocal attempts
            attempts += 1

            if attempts == 1:
                raise BufferError("Local producer queue full")

            self._queue_message(**kwargs)

        self.producer.produce.side_effect = produce

        count = self.publisher.publish_events([self.event])

        self.assertEqual(count, 1)
        self.assertEqual(attempts, 2)

        poll_calls = self.producer.poll.call_args_list

        self.assertTrue(
            any(call.args[0] > 0 for call in poll_calls)
        )

    def test_delivery_callback_failure_raises_error(
        self,
    ) -> None:
        def fail_delivery(timeout):
            for callback, message in self.pending_deliveries:
                callback(
                    "Broker rejected message",
                    message,
                )

            self.pending_deliveries.clear()
            return 0

        self.producer.flush.side_effect = fail_delivery

        with self.assertRaisesRegex(
            KafkaPublishError, "failed=1"
        ):
            self.publisher.publish_events([self.event])

    def test_partial_delivery_failure_raises_error(
        self,
    ) -> None:
        second_event = deepcopy(self.event)
        second_event["serialNumber"] = "EDGE-002"

        def partial_delivery(timeout):
            for index, (callback, message) in enumerate(
                self.pending_deliveries
            ):
                error = (
                    None if index == 0
                    else "Delivery failed"
                )

                callback(error, message)

            self.pending_deliveries.clear()
            return 0

        self.producer.flush.side_effect = partial_delivery

        with self.assertRaisesRegex(
            KafkaPublishError, "delivered=1, failed=1"
        ):
            self.publisher.publish_events([
                self.event,
                second_event,
            ])

    def test_unconfirmed_delivery_raises_error(self) -> None:
        self.producer.flush.side_effect = None
        self.producer.flush.return_value = 1

        with self.assertRaisesRegex(
            KafkaPublishError, "pending=1"
        ):
            self.publisher.publish_events([self.event])

    def test_missing_delivery_callback_raises_error(
        self,
    ) -> None:
        # Even if flush reports an empty queue, delivery
        # must be confirmed through the callback.
        self.producer.flush.side_effect = None
        self.producer.flush.return_value = 0

        with self.assertRaisesRegex(
            KafkaPublishError, "delivered=0"
        ):
            self.publisher.publish_events([self.event])

    @patch(
        "sdwan_orchestration.kafka_publisher.time.monotonic"
    )
    def test_publishing_deadline_is_enforced(
        self, mock_monotonic: Mock
    ) -> None:
        mock_monotonic.side_effect = [
            0.0,   # Batch starts.
            0.0,   # First enqueue attempt.
            31.0,  # Deadline exceeded before retry.
            31.0,  # Remaining flush timeout.
        ]

        self.producer.produce.side_effect = BufferError(
            "Local producer queue full"
        )

        with self.assertRaisesRegex(
            KafkaPublishError, "deadline exceeded"
        ):
            self.publisher.publish_events([self.event])

        self.producer.produce.assert_called_once()
        self.producer.flush.assert_called_once_with(0.0)

    def test_producer_exception_is_reported(self) -> None:
        self.producer.produce.side_effect = KafkaException(
            "Producer unavailable"
        )

        with self.assertRaises(KafkaPublishError) as raised:
            self.publisher.publish_events([self.event])

        self.assertIsInstance(
            raised.exception.__cause__,
            KafkaException,
        )

        self.producer.flush.assert_called_once()

    def test_unresolved_previous_batch_prevents_reuse(
        self,
    ) -> None:
        self.producer.__len__.return_value = 1

        with self.assertRaisesRegex(
            KafkaPublishError, "unresolved messages"
        ):
            self.publisher.publish_events([self.event])

        self.producer.produce.assert_not_called()

    def test_successful_producer_can_publish_another_batch(
        self,
    ) -> None:
        first_count = self.publisher.publish_events(
            [self.event]
        )

        second_event = deepcopy(self.event)
        second_event["serialNumber"] = "EDGE-002"

        second_count = self.publisher.publish_events(
            [second_event]
        )

        self.assertEqual(first_count, 1)
        self.assertEqual(second_count, 1)
        self.assertEqual(self.producer.produce.call_count, 2)
        self.assertEqual(self.producer.flush.call_count, 2)


if __name__ == "__main__":
    unittest.main()
