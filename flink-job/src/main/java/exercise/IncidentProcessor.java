
package exercise;

import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class IncidentProcessor extends
    KeyedProcessFunction<String, NetworkEvent, IncidentEvent> {

    private static final long serialVersionUID = 1L;

    private static final long DEVICE_HOLD_MILLIS =
        Duration.ofMinutes(5).toMillis();

    private static final long LINK_HOLD_MILLIS =
        Duration.ofMinutes(10).toMillis();

    private transient ValueState<NetworkEvent> latestObservation;
    private transient ValueState<IncidentState> deviceState;
    private transient MapState<String, IncidentState> linkStates;

    @Override
    public void open(Configuration parameters) throws Exception {
        latestObservation = getRuntimeContext().getState(
            new ValueStateDescriptor<>(
                "latest-observation",
                NetworkEvent.class
            )
        );

        deviceState = getRuntimeContext().getState(
            new ValueStateDescriptor<>(
                "device-incident-state",
                IncidentState.class
            )
        );

        linkStates = getRuntimeContext().getMapState(
            new MapStateDescriptor<>(
                "link-incident-states",
                String.class,
                IncidentState.class
            )
        );
    }

    @Override
    public void processElement(
        NetworkEvent event,
        Context context,
        Collector<IncidentEvent> out
    ) throws Exception {

        event.validate();

        NetworkEvent previous = latestObservation.value();

        // Ignore duplicate and out-of-order observations.
        if (previous != null &&
            !event.observationTime().isAfter(
                previous.observationTime()
            )) {
            return;
        }

        latestObservation.update(event);

        TimerService timers = context.timerService();
        long now = timers.currentProcessingTime();

        if (event.isNeverActivated()) {
            cancelPendingDevice(timers);
            cancelPendingLinks(timers);
            return;
        }

        processDevice(event, now, timers, out);

        // Link failures are not independently actionable
        // while the entire device is offline.
        if (event.isOffline()) {
            cancelPendingLinks(timers);
            return;
        }

        processLinks(event, now, timers, out);
    }

    private void processDevice(
        NetworkEvent event,
        long now,
        TimerService timers,
        Collector<IncidentEvent> out
    ) throws Exception {

        IncidentState state = deviceState.value();

        if (state == null) {
            state = new IncidentState();
        }

        if (event.isOffline()) {
            if (state.isHealthy()) {
                state.startPending(
                    event.observedAt,
                    now,
                    DEVICE_HOLD_MILLIS
                );

                deviceState.update(state);

                timers.registerProcessingTimeTimer(
                    state.timerTimestamp
                );
            }

            return;
        }

        if (state.isPending()) {
            long deadline = state.timerTimestamp;

            deviceState.clear();

            deleteTimerIfUnused(deadline, timers);

        } else if (state.isOpen()) {
            out.collect(buildIncident(
                event,
                null,
                state,
                IncidentEvent.IncidentStatus.RECOVERED,
                now
            ));

            deviceState.clear();
        }
    }

    private void processLinks(
        NetworkEvent event,
        long now,
        TimerService timers,
        Collector<IncidentEvent> out
    ) throws Exception {

        for (NetworkEvent.Link link : event.links) {
            String interfaceName = link.interfaceName;

            IncidentState state = linkStates.get(
                interfaceName
            );

            if (state == null) {
                state = new IncidentState();
            }

            if (link.isDisconnected()) {
                if (state.isHealthy()) {
                    state.startPending(
                        event.observedAt,
                        now,
                        LINK_HOLD_MILLIS
                    );

                    linkStates.put(interfaceName, state);

                    timers.registerProcessingTimeTimer(
                        state.timerTimestamp
                    );
                }

                continue;
            }

            if (state.isPending()) {
                long deadline = state.timerTimestamp;

                linkStates.remove(interfaceName);

                deleteTimerIfUnused(deadline, timers);

            } else if (state.isOpen()) {
                out.collect(buildIncident(
                    event,
                    link,
                    state,
                    IncidentEvent.IncidentStatus.RECOVERED,
                    now
                ));

                linkStates.remove(interfaceName);
            }
        }
    }

    @Override
    public void onTimer(
        long timestamp,
        OnTimerContext context,
        Collector<IncidentEvent> out
    ) throws Exception {

        NetworkEvent event = latestObservation.value();

        if (event == null || event.isNeverActivated()) {
            return;
        }

        long now = context.timerService()
            .currentProcessingTime();

        processDeviceTimer(event, timestamp, now, out);

        if (!event.isConnected()) {
            return;
        }

        processLinkTimers(event, timestamp, now, out);
    }

    private void processDeviceTimer(
        NetworkEvent event,
        long timestamp,
        long now,
        Collector<IncidentEvent> out
    ) throws Exception {

        IncidentState state = deviceState.value();

        if (state == null ||
            !state.isPending() ||
            state.timerTimestamp != timestamp ||
            !event.isOffline()) {
            return;
        }

        state.openIncident(
            createIncidentId(event, null, state),
            formatTime(now)
        );

        deviceState.update(state);

        out.collect(buildIncident(
            event,
            null,
            state,
            IncidentEvent.IncidentStatus.OPEN,
            now
        ));
    }

    private void processLinkTimers(
        NetworkEvent event,
        long timestamp,
        long now,
        Collector<IncidentEvent> out
    ) throws Exception {

        List<String> dueInterfaces = new ArrayList<>();

        for (Map.Entry<String, IncidentState> entry
            : linkStates.entries()) {

            IncidentState state = entry.getValue();

            if (state.isPending() &&
                state.timerTimestamp == timestamp) {

                dueInterfaces.add(entry.getKey());
            }
        }

        for (String interfaceName : dueInterfaces) {
            IncidentState state = linkStates.get(
                interfaceName
            );

            NetworkEvent.Link link = findLink(
                event,
                interfaceName
            );

            // Missing telemetry is not evidence of failure.
            // Require the latest snapshot to contain the link.
            if (link == null || !link.isDisconnected()) {
                linkStates.remove(interfaceName);
                continue;
            }

            state.openIncident(
                createIncidentId(event, link, state),
                formatTime(now)
            );

            linkStates.put(interfaceName, state);

            out.collect(buildIncident(
                event,
                link,
                state,
                IncidentEvent.IncidentStatus.OPEN,
                now
            ));
        }
    }

    private void cancelPendingDevice(
        TimerService timers
    ) throws Exception {

        IncidentState state = deviceState.value();

        if (state != null && state.isPending()) {
            long deadline = state.timerTimestamp;

            deviceState.clear();

            deleteTimerIfUnused(deadline, timers);
        }
    }

    private void cancelPendingLinks(
        TimerService timers
    ) throws Exception {

        List<String> pendingInterfaces = new ArrayList<>();

        for (Map.Entry<String, IncidentState> entry
            : linkStates.entries()) {

            if (entry.getValue().isPending()) {
                pendingInterfaces.add(entry.getKey());
            }
        }

        for (String interfaceName : pendingInterfaces) {
            IncidentState state = linkStates.get(
                interfaceName
            );

            long deadline = state.timerTimestamp;

            linkStates.remove(interfaceName);

            deleteTimerIfUnused(deadline, timers);
        }
    }

    private void deleteTimerIfUnused(
        long timestamp,
        TimerService timers
    ) throws Exception {

        IncidentState device = deviceState.value();

        if (device != null &&
            device.isPending() &&
            device.timerTimestamp == timestamp) {
            return;
        }

        // Flink deduplicates timers by key and timestamp.
        // Another link may still depend on this timer.
        for (IncidentState state : linkStates.values()) {
            if (state.isPending() &&
                state.timerTimestamp == timestamp) {
                return;
            }
        }

        timers.deleteProcessingTimeTimer(timestamp);
    }

    private static NetworkEvent.Link findLink(
        NetworkEvent event,
        String interfaceName
    ) {
        for (NetworkEvent.Link link : event.links) {
            if (interfaceName.equals(link.interfaceName)) {
                return link;
            }
        }

        return null;
    }

    private static String createIncidentId(
        NetworkEvent event,
        NetworkEvent.Link link,
        IncidentState state
    ) {
        String identity = event.serialNumber
            + "|" + (link == null
                ? "DEVICE"
                : "LINK|" + link.interfaceName)
            + "|" + state.firstFailureObservedAt;

        return UUID.nameUUIDFromBytes(
            identity.getBytes(StandardCharsets.UTF_8)
        ).toString();
    }

    private static IncidentEvent buildIncident(
        NetworkEvent event,
        NetworkEvent.Link link,
        IncidentState state,
        IncidentEvent.IncidentStatus status,
        long now
    ) {
        IncidentEvent incident = new IncidentEvent();

        incident.incidentId = state.incidentId;

        incident.incidentType = link == null
            ? IncidentEvent.IncidentType.DEVICE_OUTAGE
            : IncidentEvent.IncidentType.LINK_OUTAGE;

        incident.status = status;

        incident.serialNumber = event.serialNumber;
        incident.deviceName = event.name;
        incident.vendorHost = event.vendorHost;

        incident.inventoryMatched = event.inventoryMatched;
        incident.companyId = event.companyId;
        incident.companyName = event.companyName;
        incident.siteId = event.siteId;
        incident.siteName = event.siteName;
        incident.managementStatus = event.managementStatus;
        incident.serviceTier = event.serviceTier;

        if (link != null) {
            incident.interfaceName = link.interfaceName;
            incident.circuitId = link.circuitId;
            incident.carrier = link.carrier;
        }

        incident.firstFailureObservedAt =
            state.firstFailureObservedAt;

        incident.observedAt = event.observedAt;
        incident.openedAt = state.openedAt;
        incident.emittedAt = formatTime(now);

        incident.holdDurationSeconds = (
            link == null
                ? DEVICE_HOLD_MILLIS
                : LINK_HOLD_MILLIS
        ) / 1000;

        if (status ==
            IncidentEvent.IncidentStatus.RECOVERED) {

            incident.recoveredAt = formatTime(now);
        }

        return incident;
    }

    private static String formatTime(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis).toString();
    }
}
