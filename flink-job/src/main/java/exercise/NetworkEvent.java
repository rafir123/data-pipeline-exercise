
package exercise;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@JsonIgnoreProperties(ignoreUnknown = true)
public class NetworkEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum EdgeState {
        CONNECTED,
        OFFLINE,
        NEVER_ACTIVATED
    }

    public enum LinkState {
        STABLE,
        DISCONNECTED
    }

    public Integer schemaVersion;
    public String serialNumber;
    public String vendorHost;
    public String observedAt;

    // Vendor device information
    public String id;
    public String name;
    public String modelNumber;
    public EdgeState edgeState;
    public String edgeStateTime;
    public String lastContact;

    // Company inventory information
    public Boolean inventoryMatched;
    public String companyId;
    public String companyName;
    public String siteId;
    public String siteName;
    public String city;
    public String region;
    public String managementStatus;
    public String serviceTier;

    public List<Link> links;

    public NetworkEvent() {
        // Required for Jackson and Flink POJO serialization.
    }

    public void validate() {
        if (schemaVersion == null || schemaVersion != 1) {
            throw new IllegalArgumentException(
                "Unsupported network event schema version: "
                    + schemaVersion
            );
        }

        requireNonBlank(serialNumber, "serialNumber");
        requireNonBlank(vendorHost, "vendorHost");
        requireNonBlank(observedAt, "observedAt");

        if (edgeState == null) {
            throw new IllegalArgumentException(
                "Missing edgeState for device " + serialNumber
            );
        }

        observationTime();

        if (links == null) {
            throw new IllegalArgumentException(
                "Missing links for device " + serialNumber
            );
        }

        Set<String> interfaces = new HashSet<>();

        for (Link link : links) {
            if (link == null) {
                throw new IllegalArgumentException(
                    "Null link for device " + serialNumber
                );
            }

            link.validate();

            if (!interfaces.add(link.interfaceName)) {
                throw new IllegalArgumentException(
                    "Duplicate interface " + link.interfaceName
                        + " for device " + serialNumber
                );
            }
        }
    }

    public Instant observationTime() {
        requireNonBlank(observedAt, "observedAt");

        try {
            return Instant.parse(observedAt);
        } catch (DateTimeParseException exception) {
            throw new IllegalArgumentException(
                "Invalid observedAt for device " + serialNumber
                    + ": " + observedAt,
                exception
            );
        }
    }

    public boolean isOffline() {
        return edgeState == EdgeState.OFFLINE;
    }

    public boolean isConnected() {
        return edgeState == EdgeState.CONNECTED;
    }

    public boolean isNeverActivated() {
        return edgeState == EdgeState.NEVER_ACTIVATED;
    }

    private static void requireNonBlank(
        String value,
        String field
    ) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(
                "Missing or empty required field: " + field
            );
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Link implements Serializable {

        private static final long serialVersionUID = 1L;

        // Vendor link information
        public String id;

        @JsonProperty("interface")
        public String interfaceName;

        public String displayName;
        public String ipAddress;
        public LinkState state;
        public String vpnState;
        public String networkSide;
        public String networkType;
        public String lastActive;

        // Company inventory information
        public Boolean inventoryMatched;
        public String circuitId;
        public String carrier;
        public String companyDisplayName;

        public Link() {
            // Required for Jackson and Flink POJO serialization.
        }

        public void validate() {
            requireNonBlank(interfaceName, "link.interface");

            if (state == null) {
                throw new IllegalArgumentException(
                    "Missing state for interface " + interfaceName
                );
            }
        }

        public boolean isDisconnected() {
            return state == LinkState.DISCONNECTED;
        }

        public boolean isStable() {
            return state == LinkState.STABLE;
        }
    }
}
