
package exercise;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IncidentProcessorTest {

    private static final long MINUTE = 60_000L;
    private static final long DEVICE_HOLD = 5 * MINUTE;
    private static final long LINK_HOLD = 10 * MINUTE;

    private static final Instant BASE_TIME =
        Instant.parse("2026-01-01T00:00:00Z");

    private KeyedOneInputStreamOperatorTestHarness<
        String, NetworkEvent, IncidentEvent> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = new KeyedOneInputStreamOperatorTestHarness<>(
            new KeyedProcessOperator<>(new IncidentProcessor()),
            event -> event.serialNumber,
            Types.STRING
        );

        harness.open();
        harness.setProcessingTime(0L);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void healthyDeviceProducesNoIncident() throws Exception {
        send(connected(0));

        advanceTo(20 * MINUTE);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void deviceOutageOpensAfterFiveMinutes() throws Exception {
        send(offline(0));

        advanceTo(DEVICE_HOLD - 1);

        assertTrue(incidents().isEmpty());

        advanceTo(DEVICE_HOLD);

        IncidentEvent incident = onlyIncident();

        assertEquals(
            IncidentEvent.IncidentType.DEVICE_OUTAGE,
            incident.incidentType
        );

        assertEquals(
            IncidentEvent.IncidentStatus.OPEN,
            incident.status
        );

        assertEquals("EDGE-001", incident.serialNumber);
        assertEquals(300L, incident.holdDurationSeconds);
        assertNotNull(incident.incidentId);
        assertNull(incident.interfaceName);
        assertNull(incident.recoveredAt);
    }

    @Test
    void deviceRecoveryBeforeThresholdCancelsIncident()
        throws Exception {

        send(offline(0));

        advanceTo(3 * MINUTE);
        send(connected(3));

        advanceTo(20 * MINUTE);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void repeatedDeviceFailureDoesNotRestartTimer()
        throws Exception {

        send(offline(0));

        advanceTo(3 * MINUTE);
        send(offline(3));

        advanceTo(DEVICE_HOLD);

        IncidentEvent incident = onlyIncident();

        assertEquals(
            BASE_TIME.toString(),
            incident.firstFailureObservedAt
        );

        assertEquals(
            BASE_TIME.plusSeconds(180).toString(),
            incident.observedAt
        );
    }

    @Test
    void deviceRecoveryUsesOriginalIncidentId()
        throws Exception {

        send(offline(0));
        advanceTo(DEVICE_HOLD);

        IncidentEvent opened = onlyIncident();

        advanceTo(6 * MINUTE);
        send(connected(6));

        List<IncidentEvent> events = incidents();

        assertEquals(2, events.size());

        IncidentEvent recovered = events.get(1);

        assertEquals(
            IncidentEvent.IncidentStatus.RECOVERED,
            recovered.status
        );

        assertEquals(opened.incidentId, recovered.incidentId);
        assertEquals(opened.openedAt, recovered.openedAt);
        assertNotNull(recovered.recoveredAt);
    }

    @Test
    void repeatedFailureDoesNotDuplicateOpenIncident()
        throws Exception {

        send(offline(0));
        advanceTo(DEVICE_HOLD);

        advanceTo(6 * MINUTE);
        send(offline(6));

        advanceTo(30 * MINUTE);

        assertEquals(1, incidents().size());
    }

    @Test
    void repeatedHealthyObservationDoesNotDuplicateRecovery()
        throws Exception {

        send(offline(0));
        advanceTo(DEVICE_HOLD);

        advanceTo(6 * MINUTE);
        send(connected(6));

        advanceTo(9 * MINUTE);
        send(connected(9));

        assertEquals(2, incidents().size());
    }

    @Test
    void newOutageCreatesNewIncidentId() throws Exception {
        send(offline(0));
        advanceTo(DEVICE_HOLD);

        advanceTo(6 * MINUTE);
        send(connected(6));

        advanceTo(9 * MINUTE);
        send(offline(9));

        advanceTo(14 * MINUTE);

        List<IncidentEvent> events = incidents();

        assertEquals(3, events.size());

        assertNotEquals(
            events.get(0).incidentId,
            events.get(2).incidentId
        );
    }

    @Test
    void linkOutageOpensAfterTenMinutes() throws Exception {
        send(connected(0, disconnectedLink("GE1")));

        advanceTo(LINK_HOLD - 1);

        assertTrue(incidents().isEmpty());

        advanceTo(LINK_HOLD);

        IncidentEvent incident = onlyIncident();

        assertEquals(
            IncidentEvent.IncidentType.LINK_OUTAGE,
            incident.incidentType
        );

        assertEquals(
            IncidentEvent.IncidentStatus.OPEN,
            incident.status
        );

        assertEquals("GE1", incident.interfaceName);
        assertEquals("CIRCUIT-GE1", incident.circuitId);
        assertEquals(600L, incident.holdDurationSeconds);
    }

    @Test
    void linkRecoveryBeforeThresholdCancelsIncident()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));

        advanceTo(6 * MINUTE);
        send(connected(6, stableLink("GE1")));

        advanceTo(20 * MINUTE);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void repeatedLinkFailureDoesNotRestartTimer()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));

        advanceTo(6 * MINUTE);
        send(connected(6, disconnectedLink("GE1")));

        advanceTo(LINK_HOLD);

        assertEquals("GE1", onlyIncident().interfaceName);
    }

    @Test
    void linkRecoveryUsesOriginalIncidentId()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));
        advanceTo(LINK_HOLD);

        IncidentEvent opened = onlyIncident();

        advanceTo(12 * MINUTE);
        send(connected(12, stableLink("GE1")));

        List<IncidentEvent> events = incidents();

        assertEquals(2, events.size());

        IncidentEvent recovered = events.get(1);

        assertEquals(
            IncidentEvent.IncidentStatus.RECOVERED,
            recovered.status
        );

        assertEquals(opened.incidentId, recovered.incidentId);
        assertEquals("GE1", recovered.interfaceName);
    }

    @Test
    void offlineDeviceSuppressesLinkIncidents()
        throws Exception {

        send(offline(0, disconnectedLink("GE1")));

        advanceTo(20 * MINUTE);

        IncidentEvent incident = onlyIncident();

        assertEquals(
            IncidentEvent.IncidentType.DEVICE_OUTAGE,
            incident.incidentType
        );
    }

    @Test
    void deviceGoingOfflineCancelsPendingLinkTimer()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));

        advanceTo(3 * MINUTE);
        send(offline(3, disconnectedLink("GE1")));

        advanceTo(20 * MINUTE);

        IncidentEvent incident = onlyIncident();

        assertEquals(
            IncidentEvent.IncidentType.DEVICE_OUTAGE,
            incident.incidentType
        );
    }

    @Test
    void linkHoldRestartsWhenDeviceReconnects()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));

        advanceTo(3 * MINUTE);
        send(offline(3, disconnectedLink("GE1")));

        advanceTo(6 * MINUTE);
        send(connected(6, disconnectedLink("GE1")));

        advanceTo(16 * MINUTE - 1);

        assertTrue(incidents().isEmpty());

        advanceTo(16 * MINUTE);

        assertEquals(
            IncidentEvent.IncidentType.LINK_OUTAGE,
            onlyIncident().incidentType
        );
    }

    @Test
    void openLinkIncidentSurvivesDeviceOutage()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));
        advanceTo(LINK_HOLD);

        IncidentEvent linkIncident = onlyIncident();

        advanceTo(11 * MINUTE);
        send(offline(11, disconnectedLink("GE1")));

        advanceTo(16 * MINUTE);

        assertEquals(2, incidents().size());

        advanceTo(17 * MINUTE);
        send(connected(17, disconnectedLink("GE1")));

        assertEquals(3, incidents().size());

        advanceTo(18 * MINUTE);
        send(connected(18, stableLink("GE1")));

        List<IncidentEvent> events = incidents();

        assertEquals(4, events.size());

        IncidentEvent recoveredLink = events.get(3);

        assertEquals(
            IncidentEvent.IncidentStatus.RECOVERED,
            recoveredLink.status
        );

        assertEquals(
            linkIncident.incidentId,
            recoveredLink.incidentId
        );
    }

    @Test
    void neverActivatedDeviceProducesNoIncident()
        throws Exception {

        send(event(
            "EDGE-001",
            0,
            NetworkEvent.EdgeState.NEVER_ACTIVATED
        ));

        advanceTo(30 * MINUTE);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void neverActivatedCancelsPendingDeviceIncident()
        throws Exception {

        send(offline(0));

        advanceTo(3 * MINUTE);

        send(event(
            "EDGE-001",
            3,
            NetworkEvent.EdgeState.NEVER_ACTIVATED
        ));

        advanceTo(20 * MINUTE);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void duplicateObservationIsIgnored() throws Exception {
        send(offline(0));

        advanceTo(3 * MINUTE);

        // Same observation timestamp, conflicting state.
        send(connected(0));

        advanceTo(DEVICE_HOLD);

        assertEquals(
            IncidentEvent.IncidentStatus.OPEN,
            onlyIncident().status
        );
    }

    @Test
    void olderObservationCannotCancelPendingIncident()
        throws Exception {

        send(offline(3));

        advanceTo(2 * MINUTE);
        send(connected(1));

        advanceTo(DEVICE_HOLD);

        assertEquals(
            IncidentEvent.IncidentStatus.OPEN,
            onlyIncident().status
        );
    }

    @Test
    void multipleLinksCanShareSameTimer() throws Exception {
        send(connected(
            0,
            disconnectedLink("GE1"),
            disconnectedLink("GE2")
        ));

        advanceTo(LINK_HOLD);

        List<IncidentEvent> events = incidents();

        assertEquals(2, events.size());

        assertTrue(events.stream().anyMatch(
            incident -> "GE1".equals(incident.interfaceName)
        ));

        assertTrue(events.stream().anyMatch(
            incident -> "GE2".equals(incident.interfaceName)
        ));

        assertNotEquals(
            events.get(0).incidentId,
            events.get(1).incidentId
        );
    }

    @Test
    void cancellingOneLinkPreservesSharedTimer()
        throws Exception {

        send(connected(
            0,
            disconnectedLink("GE1"),
            disconnectedLink("GE2")
        ));

        advanceTo(3 * MINUTE);

        send(connected(
            3,
            stableLink("GE1"),
            disconnectedLink("GE2")
        ));

        advanceTo(LINK_HOLD);

        assertEquals("GE2", onlyIncident().interfaceName);
    }

    @Test
    void deviceStateIsIsolatedBySerialNumber()
        throws Exception {

        send(offline(0));

        send(event(
            "EDGE-002",
            0,
            NetworkEvent.EdgeState.CONNECTED
        ));

        advanceTo(DEVICE_HOLD);

        assertEquals("EDGE-001", onlyIncident().serialNumber);
    }

    @Test
    void missingInventoryDoesNotSuppressIncident()
        throws Exception {

        NetworkEvent event = offline(0);

        event.inventoryMatched = false;
        event.companyId = null;
        event.companyName = null;

        send(event);

        advanceTo(DEVICE_HOLD);

        IncidentEvent incident = onlyIncident();

        assertEquals(Boolean.FALSE, incident.inventoryMatched);
        assertNull(incident.companyId);
    }

    @Test
    void missingLinkDoesNotOpenIncident()
        throws Exception {

        send(connected(0, disconnectedLink("GE1")));

        advanceTo(3 * MINUTE);
        send(connected(3));

        advanceTo(LINK_HOLD);

        assertTrue(incidents().isEmpty());
    }

    @Test
    void incidentContainsCompanyMetadata()
        throws Exception {

        send(offline(0));
        advanceTo(DEVICE_HOLD);

        IncidentEvent incident = onlyIncident();

        assertEquals("COMPANY-001", incident.companyId);
        assertEquals("Example Company", incident.companyName);
        assertEquals("SITE-001", incident.siteId);
        assertEquals("host_1", incident.vendorHost);
        assertEquals(Boolean.TRUE, incident.inventoryMatched);
    }

    @Test
    void unmanagedDeviceRemainsEligible()
        throws Exception {

        NetworkEvent event = offline(0);
        event.managementStatus = "UNMANAGED";

        send(event);
        advanceTo(DEVICE_HOLD);

        assertEquals(
            "UNMANAGED",
            onlyIncident().managementStatus
        );
    }

    @Test
    void malformedNetworkEventIsRejected() {
        NetworkEvent event = offline(0);
        event.schemaVersion = 999;

        assertThrows(
            IllegalArgumentException.class,
            () -> send(event)
        );
    }

    // Test helpers

    private void send(NetworkEvent event) throws Exception {
        harness.processElement(new StreamRecord<>(event));
    }

    private void advanceTo(long timestamp) throws Exception {
        harness.setProcessingTime(timestamp);
    }

    private List<IncidentEvent> incidents() {
        return harness.extractOutputValues();
    }

    private IncidentEvent onlyIncident() {
        List<IncidentEvent> events = incidents();

        assertEquals(1, events.size());

        return events.get(0);
    }

    private static NetworkEvent connected(
        long minute,
        NetworkEvent.Link... links
    ) {
        return event(
            "EDGE-001",
            minute,
            NetworkEvent.EdgeState.CONNECTED,
            links
        );
    }

    private static NetworkEvent offline(
        long minute,
        NetworkEvent.Link... links
    ) {
        return event(
            "EDGE-001",
            minute,
            NetworkEvent.EdgeState.OFFLINE,
            links
        );
    }

    private static NetworkEvent event(
        String serialNumber,
        long minute,
        NetworkEvent.EdgeState edgeState,
        NetworkEvent.Link... links
    ) {
        NetworkEvent event = new NetworkEvent();

        event.schemaVersion = 1;
        event.serialNumber = serialNumber;
        event.vendorHost = "host_1";
        event.name = "Test Device";
        event.observedAt = BASE_TIME
            .plusSeconds(minute * 60)
            .toString();

        event.edgeState = edgeState;

        event.inventoryMatched = true;
        event.companyId = "COMPANY-001";
        event.companyName = "Example Company";
        event.siteId = "SITE-001";
        event.siteName = "Example Site";
        event.managementStatus = "MANAGED";
        event.serviceTier = "STANDARD";

        event.links = Arrays.asList(links);

        return event;
    }

    private static NetworkEvent.Link disconnectedLink(
        String interfaceName
    ) {
        return link(
            interfaceName,
            NetworkEvent.LinkState.DISCONNECTED
        );
    }

    private static NetworkEvent.Link stableLink(
        String interfaceName
    ) {
        return link(
            interfaceName,
            NetworkEvent.LinkState.STABLE
        );
    }

    private static NetworkEvent.Link link(
        String interfaceName,
        NetworkEvent.LinkState state
    ) {
        NetworkEvent.Link link = new NetworkEvent.Link();

        link.interfaceName = interfaceName;
        link.state = state;
        link.circuitId = "CIRCUIT-" + interfaceName;
        link.carrier = "Example Carrier";
        link.inventoryMatched = true;

        return link;
    }
}
