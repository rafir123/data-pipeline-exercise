import os


class Settings:
    def __init__(self) -> None:
        self.vendor_api_base = os.environ.get(
            "VENDOR_API_BASE", "http://vendor-api:8080"
        ).rstrip("/")

        self.kafka_bootstrap = os.environ.get(
            "KAFKA_BOOTSTRAP", "kafka:9093"
        )

        self.network_events_topic = os.environ.get(
            "NETWORK_EVENTS_TOPIC", "network-events"
        )

        self.network_incidents_topic = os.environ.get(
            "NETWORK_INCIDENTS_TOPIC", "network-incidents"
        )

        # Vendor hosts can take up to three minutes to respond.
        self.http_connect_timeout_seconds = float(
            os.environ.get("HTTP_CONNECT_TIMEOUT_SECONDS", "5")
        )

        self.http_read_timeout_seconds = float(
            os.environ.get("HTTP_READ_TIMEOUT_SECONDS", "210")
        )

        self.vendor_max_workers = int(
            os.environ.get("VENDOR_MAX_WORKERS", "3")
        )

        self.kafka_delivery_timeout_seconds = int(
            os.environ.get("KAFKA_DELIVERY_TIMEOUT_SECONDS", "30")
        )

        self._validate()

    def _validate(self) -> None:
        if self.http_connect_timeout_seconds <= 0:
            raise ValueError(
                "HTTP_CONNECT_TIMEOUT_SECONDS must be positive"
            )

        if self.http_read_timeout_seconds <= 0:
            raise ValueError(
                "HTTP_READ_TIMEOUT_SECONDS must be positive"
            )

        if self.vendor_max_workers <= 0:
            raise ValueError(
                "VENDOR_MAX_WORKERS must be positive"
            )

        if self.kafka_delivery_timeout_seconds <= 0:
            raise ValueError(
                "KAFKA_DELIVERY_TIMEOUT_SECONDS must be positive"
            )


SETTINGS = Settings()
