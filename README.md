# SD-WAN Network Monitoring Pipeline

## Overview

An end-to-end network monitoring pipeline that collects vendor device observations, enriches them with company inventory, and detects device and link outages.

- **Dagster:** Concurrent vendor data collection, inventory enrichment, and Kafka publishing.
- **Flink:** Stateful incident detection, outage hold timers, and recovery notifications.
- **Kafka:** Event transport between the two pipelines.

## 1. Prerequisites

- Docker
- Docker Compose v2

Python, Java, and Maven are only required when running unit tests locally.

## 2. Getting Started

From the repository root, start the application:

```bash
docker compose up -d --build
```

Verify container status:

```bash
docker compose ps -a
```

The `kafka-init` and `flink-job` containers are expected to exit successfully after initialization.

The Dagster schedule and Flink job start automatically. No manual configuration is required.

### Service Endpoints

| Service | URL |
|---|---|
| Vendor API | http://localhost:8080 |
| Swagger | http://localhost:8080/swagger |
| Dagster UI | http://localhost:3000 |
| Flink UI | http://localhost:8081 |
| Kafka UI | http://localhost:8082 |

Verify API health:

```bash
curl http://localhost:8080/health
```

## 3. Verify the Dagster Pipeline

Open the Dagster UI at http://localhost:3000.

1. Navigate to **Automation** and verify that `network_polling_schedule` is enabled.
2. Navigate to **Runs** to monitor pipeline execution.
3. Open a completed run to inspect asset materializations and publication metadata.

The schedule evaluates every three minutes. Vendor hosts are queried concurrently, and successful responses are published as they become available.

| Host | Response Time | Devices |
|---|---:|---:|
| host_1 | 1 minute | 100 |
| host_2 | 2 minutes | 200 |
| host_3 | 3 minutes | 1,000 |
| **Total** | | **1,300** |

Company inventory is initialized on the first run and refreshed when it is at least 24 hours old.

Overlapping scheduled runs are skipped. With the original vendor delays, the observed effective polling interval is approximately six minutes.

### View Network Events

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic network-events \
  --from-beginning
```

Alternatively, inspect the `network-events` topic through the Kafka UI.

A complete successful polling run publishes:

- 1,300 device observations.
- 1,297 inventory-matched devices.
- 3 inventory-unmatched devices.

Allow approximately three minutes after the first polling run starts for all host responses to arrive.

## 4. Verify the Flink Pipeline

Open the Flink UI at http://localhost:8081 and confirm that `network-incident-detection` is running.

The job consumes network observations and publishes incidents according to the following rules:

| Condition | Hold Duration |
|---|---:|
| Device offline | 5 minutes |
| Link disconnected while device is connected | 10 minutes |

Repeated failures do not reset hold timers. Recovery before the hold expires cancels the pending incident. Recovery after an incident opens publishes a `RECOVERED` event with the same incident ID.

### View Network Incidents

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic network-incidents \
  --from-beginning
```

Alternatively, inspect the `network-incidents` topic through the Kafka UI.

Allow approximately 15–20 minutes from a fresh startup to observe device incidents, link incidents, and potential recovery events. Actual results depend on simulator state transitions.

## 5. Key Design Decisions

| Area | Approach |
|---|---|
| Host collection | Concurrent requests using a bounded thread pool. |
| Overlapping runs | Skip scheduled ticks while a pipeline run is active. |
| Inventory | Persist separately and refresh every 24 hours on an eligible run. |
| Partial host failures | Publish successful host responses; missing telemetry remains unknown. |
| Unmatched devices | Publish vendor-only devices without company metadata; exclude company-only devices from network observations. |
| Event publishing | Full device snapshots keyed by serial number. |
| Incident timers | Processing-time timers; reject duplicate and older observations using vendor timestamps. |
| Incident state | Keyed by device serial number, with independent per-interface link state. |
| Never-activated devices | Publish observations but suppress outage detection. |
| Offline devices | Preserve raw link states but suppress new link incidents and cancel pending link timers. |
| Recovery | Reuse the original incident ID. |

All observed devices are eligible for incident detection regardless of management status or inventory matching.

See `DESIGN.md` for detailed design decisions, assumptions, and trade-offs.

## 6. Run Unit Tests

### Python — Dagster

From the repository root:

```bash
cd dagster
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Expected result: **79 passing tests.**

### Java — Flink

Requires Java 17 and Maven.

From the repository root:

```bash
mvn -f flink-job/pom.xml clean test
```

Expected result: **28 passing tests.**

## 7. Validation Results

The application was tested end-to-end using Docker Compose with the original vendor delay scale of `1`.

| Validation | Result |
|---|---|
| Python unit tests | 79/79 passed |
| Java unit tests | 28/28 passed |
| Complete polling run | 1,300 observations |
| Inventory reuse | Verified |
| Overlapping run prevention | Verified |
| Device and link incidents | Verified |
| Incident recovery and ID matching | Verified |
| Final Flink checkpoints | 102 completed, 0 failed |

During integration testing, 27 incident openings and 9 recovery events were captured. All recovery events matched their original incident IDs.

## 8. Development and Troubleshooting

### Dagster

Python source files are mounted into the containers. Reload the code location in the Dagster UI after making changes.

View daemon logs:

```bash
docker compose logs -f dagster-daemon
```

### Flink

Rebuild and resubmit the Flink job after Java or Maven changes:

```bash
docker compose up -d --build flink-job
```

View TaskManager logs:

```bash
docker compose logs -f taskmanager
```

## 9. Stop the Application

```bash
docker compose down
```

To reset the environment and remove persisted volumes:

```bash
docker compose down -v
```

**Warning:** The second command deletes persisted application data.

## 10. Limitations and Future Improvements

- Durable Flink checkpoint storage and state restoration across deployments.
- End-to-end exactly-once delivery; incident publishing currently provides at-least-once delivery.
- Telemetry freshness handling during extended vendor collection failures.
- Dead-letter handling for malformed events.
- Production-scale partitioning, parallelism, and monitoring.
- Live infrastructure failure testing and long-running validation of inventory refresh.

Incident detection relies on the latest accepted observation. Periodic polling cannot guarantee detection of every short-lived outage or establish continuous failure between observations.

## Additional Documentation

- `DESIGN.md` — Architecture, design decisions, and trade-offs.
- `AI_USAGE.md` — AI-assisted development and validation disclosure.
