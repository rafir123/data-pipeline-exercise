
package exercise;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.io.Serializable;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class IncidentEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum IncidentType {
        DEVICE_OUTAGE,
        LINK_OUTAGE
    }

    public enum IncidentStatus {
        OPEN,
        RECOVERED
    }

    public int schemaVersion = 1;

    // Incident identity and lifecycle
    public String incidentId;
    public IncidentType incidentType;
    public IncidentStatus status;

    // Device identity
    public String serialNumber;
    public String deviceName;
    public String vendorHost;

    // Link identity (only applicable to link incidents)
    public String interfaceName;
    public String circuitId;
    public String carrier;

    // Company inventory metadata
    public Boolean inventoryMatched;
    public String companyId;
    public String companyName;
    public String siteId;
    public String siteName;
    public String managementStatus;
    public String serviceTier;

    // Incident timestamps
    public String firstFailureObservedAt;
    public String observedAt;
    public String openedAt;
    public String recoveredAt;
    public String emittedAt;

    public long holdDurationSeconds;

    public IncidentEvent() {
        // Required for Jackson and Flink POJO serialization.
    }
}
