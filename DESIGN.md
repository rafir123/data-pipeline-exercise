# SD-WAN Monitoring Pipeline — Design Document

## 1. Architecture

The solution separates data collection from incident detection, allowing each component to evolve and scale independently.

```text
Vendor API + Company Inventory API
                 |
              Dagster
                 |
        Kafka: network-events
                 |
               Flink
                 |
       Kafka: network-incidents
```

Dagster handles collection, enrichment, and event publishing. Flink maintains incident state, evaluates hold timers, and generates incident and recovery events.

## 2. Dagster — Collection and Enrichment

### Concurrent Collection and Scheduling

Vendor hosts are queried concurrently using a bounded thread pool, reducing expected collection time from six minutes to approximately three minutes. Successful host responses are published as they become available.

The schedule evaluates every three minutes. If a previous run is active, the next tick is skipped rather than queued to prevent overlapping snapshots and accumulating polling requests.

With the original vendor delays, the observed effective polling interval is approximately six minutes. This prioritizes predictable execution over strict polling frequency.

### Inventory Management

Company inventory is persisted as a separate Dagster asset and refreshed on the next eligible run after 24 hours. This avoids repeatedly fetching relatively static data.

Devices are matched by `serialNumber`, and links are matched by interface.

| Scenario | Handling |
|---|---|
| Matched device | Publish enriched observations. |
| Vendor-only device | Publish with missing company metadata and an unmatched indicator. |
| Company-only device | Do not generate observations without vendor telemetry. |
| Unmatched link | Preserve vendor data with an unmatched indicator. |

### Event Publishing and Failure Handling

Each successful host response produces a full snapshot, with one Kafka record per device containing its links, inventory metadata, and observation timestamp.

Full snapshots simplify downstream processing and replay at the expense of additional Kafka traffic. Records are keyed by device serial number.

Partial host failures do not prevent successful hosts from publishing. If all hosts fail or Kafka delivery fails, the run is marked as failed.

The Kafka producer uses idempotent publishing, delivery confirmation, and bounded timeouts.

## 3. Flink — Incident Detection

### State Management

Flink uses a `KeyedProcessFunction` keyed by device serial number.

| State | Purpose |
|---|---|
| `ValueState<NetworkEvent>` | Latest accepted observation. |
| `ValueState<IncidentState>` | Device incident state. |
| `MapState<String, IncidentState>` | Independent state for each link interface. |

Keeping device and link state under the same key simplifies outage coordination without cross-key lookups.

### Incident Lifecycle

| Condition | Hold Duration |
|---|---:|
| Device offline | 5 minutes |
| Link disconnected while device is connected | 10 minutes |

- The first failure starts a hold timer.
- Repeated failures do not reset the timer.
- Recovery before expiration cancels the pending incident.
- Timer expiration opens an incident if the latest accepted observation still indicates failure.
- Recovery after opening publishes a `RECOVERED` event using the original incident ID.

Incident IDs are deterministically generated from device identity, incident type, interface when applicable, and the initial failure observation timestamp.

Timers sharing the same device key and expiration timestamp are handled together. Canceling one pending incident does not cancel timers still required by other incidents.

### Processing Time vs. Event Time

Processing-time timers allow incidents to open after the required hold duration without waiting for additional observations.

Event-time processing would provide more consistent replay behavior but require watermark and lateness policies.

Vendor observation timestamps are used to reject duplicate and older readings. Delayed recovery observations may still arrive after an incident has opened.

### Device and Link Interaction

| Device State | Incident Behavior |
|---|---|
| `CONNECTED` | Evaluate device recovery and individual link states. |
| `OFFLINE` | Evaluate device outage, cancel pending link timers, and suppress new link incidents. |
| `NEVER_ACTIVATED` | Cancel pending timers and suppress new incidents. |

Previously opened link incidents remain open until an applicable stable link observation arrives. Disconnected links without open incidents begin a fresh hold period when the device reconnects.

Raw link states are preserved during ingestion to avoid losing telemetry.

## 4. Assumptions

- Device serial numbers are globally unique across vendor hosts.
- All observed devices are eligible for incidents regardless of management status or inventory matching.
- Successful host responses are processed independently of failed hosts.
- Incident and recovery events share the same incident ID.
- Missing telemetry is treated as unknown rather than offline. Existing timers continue based on the latest accepted observation.

These assumptions keep collection and incident processing independent while allowing business rules to be adjusted later.

## 5. Reliability and Validation

Flink checkpointing is enabled every ten seconds using exactly-once checkpointing mode for internal state consistency.

The Kafka incident sink provides at-least-once delivery. Deterministic incident IDs support downstream deduplication, but end-to-end exactly-once delivery is not guaranteed.

The solution was validated using the original vendor delay scale of `1`.

| Validation | Result |
|---|---|
| Python unit tests | 79/79 passed |
| Java unit tests | 28/28 passed |
| Observations per complete run | 1,300 |
| Inventory-matched devices | 1,297 |
| Inventory-unmatched devices | 3 |
| Incident openings captured | 27 |
| Recovery events captured | 9 |
| Final integration checkpoints | 102 completed, 0 failed |

All captured recovery events matched their original incident IDs. The README instructions were also successfully validated from a reset Docker environment.

## 6. Limitations and Future Improvements

| Area | Improvement |
|---|---|
| Polling frequency | Independent host scheduling for stricter polling cadence. |
| Telemetry freshness | Explicit stale-data policies during collection gaps. |
| Fault tolerance | Durable checkpoint storage and automated state restoration. |
| Delivery guarantees | Transactional publishing or downstream deduplication. |
| API resilience | Bounded retries and backoff. |
| Invalid events | Dead-letter handling and schema validation. |
| Scalability | Additional Kafka partitions and Flink parallelism. |
| Observability | Operational metrics and alerting. |

Live infrastructure failure testing, checkpoint restoration, and long-running validation of the 24-hour inventory refresh policy remain outstanding.

Periodic polling cannot guarantee continuous failure between observations. Short-lived outages may be missed, and missing or delayed telemetry may result in incidents based on stale observations.

The implementation prioritizes maintainability, clear component responsibilities, and reliable incident lifecycle management without introducing unnecessary infrastructure.
