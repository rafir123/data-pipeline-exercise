
package exercise;

import java.io.Serializable;

public class IncidentState implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum Status {
        HEALTHY,
        PENDING,
        OPEN
    }

    public Status status = Status.HEALTHY;

    public String incidentId;
    public String firstFailureObservedAt;
    public String openedAt;

    // Processing-time timestamps in epoch milliseconds.
    public long pendingSince;
    public long timerTimestamp;

    public IncidentState() {
        // Required for Flink POJO serialization.
    }

    public boolean isHealthy() {
        return status == Status.HEALTHY;
    }

    public boolean isPending() {
        return status == Status.PENDING;
    }

    public boolean isOpen() {
        return status == Status.OPEN;
    }

    public void startPending(
        String observedAt,
        long processingTime,
        long holdDurationMillis
    ) {
        if (!isHealthy()) {
            throw new IllegalStateException(
                "Only healthy state can transition to pending"
            );
        }

        if (holdDurationMillis <= 0) {
            throw new IllegalArgumentException(
                "Hold duration must be positive"
            );
        }

        status = Status.PENDING;
        firstFailureObservedAt = observedAt;
        pendingSince = processingTime;
        timerTimestamp = processingTime + holdDurationMillis;
    }

    public void openIncident(
        String incidentId,
        String openedAt
    ) {
        if (!isPending()) {
            throw new IllegalStateException(
                "Only pending state can transition to open"
            );
        }

        if (incidentId == null || incidentId.isBlank()) {
            throw new IllegalArgumentException(
                "Incident ID must not be empty"
            );
        }

        status = Status.OPEN;
        this.incidentId = incidentId;
        this.openedAt = openedAt;
        timerTimestamp = 0L;
    }

    public void reset() {
        status = Status.HEALTHY;
        incidentId = null;
        firstFailureObservedAt = null;
        openedAt = null;
        pendingSince = 0L;
        timerTimestamp = 0L;
    }
}
