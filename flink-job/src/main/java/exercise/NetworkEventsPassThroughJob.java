package exercise;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class NetworkEventsPassThroughJob {

    private static final long CHECKPOINT_INTERVAL_MILLIS = 10_000L;

    public static void main(String[] args) throws Exception {

        String bootstrap = getenv(
            "KAFKA_BOOTSTRAP", "kafka:9093"
        );

        String sourceTopic = getenv(
            "NETWORK_EVENTS_TOPIC", "network-events"
        );

        String sinkTopic = getenv(
            "NETWORK_INCIDENTS_TOPIC", "network-incidents"
        );

        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(1);

        env.enableCheckpointing(
            CHECKPOINT_INTERVAL_MILLIS,
            CheckpointingMode.EXACTLY_ONCE
        );

        env.getCheckpointConfig()
            .setMinPauseBetweenCheckpoints(5_000L);

        env.getCheckpointConfig()
            .setCheckpointTimeout(60_000L);

        env.getCheckpointConfig()
            .setMaxConcurrentCheckpoints(1);

        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers(bootstrap)
            .setTopics(sourceTopic)
            .setGroupId("network-incident-processor")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        KafkaSink<String> sink = KafkaSink.<String>builder()
            .setBootstrapServers(bootstrap)
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.<String>builder()
                    .setTopic(sinkTopic)
                    .setValueSerializationSchema(
                        new SimpleStringSchema()
                    )
                    .build()
            )
            .build();

        env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "network-events"
            )
            .uid("network-events-source")

            .map(new NetworkEventDeserializer())
            .name("Deserialize network events")
            .uid("network-event-deserializer")

            .keyBy(event -> event.serialNumber)

            .process(new IncidentProcessor())
            .name("Detect network incidents")
            .uid("network-incident-processor")

            .map(new IncidentEventSerializer())
            .name("Serialize incident events")
            .uid("incident-event-serializer")

            .sinkTo(sink)
            .name("network-incidents")
            .uid("network-incidents-sink");

        env.execute("network-incident-detection");
    }

    public static class NetworkEventDeserializer
        implements MapFunction<String, NetworkEvent> {

        private static final long serialVersionUID = 1L;

        private transient ObjectMapper mapper;

        @Override
        public NetworkEvent map(String payload) throws Exception {

            if (mapper == null) {
                mapper = new ObjectMapper()
                    .enable(
                        DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS
                    )
                    .enable(
                        DeserializationFeature.FAIL_ON_TRAILING_TOKENS
                    );
            }

            NetworkEvent event = mapper.readValue(
                payload,
                NetworkEvent.class
            );

            if (event == null) {
                throw new IllegalArgumentException(
                    "Network event payload must not be null"
                );
            }

            event.validate();

            return event;
        }
    }

    public static class IncidentEventSerializer
        implements MapFunction<IncidentEvent, String> {

        private static final long serialVersionUID = 1L;

        private transient ObjectMapper mapper;

        @Override
        public String map(IncidentEvent incident) throws Exception {

            if (mapper == null) {
                mapper = new ObjectMapper();
            }

            return mapper.writeValueAsString(incident);
        }
    }

    private static String getenv(String name, String fallback) {
        String value = System.getenv(name);

        return value == null || value.isBlank()
            ? fallback
            : value;
    }
}
