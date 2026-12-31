package dev.skystream.api.live;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads both topics into the hub. The group ID contains the instance ID, so every API instance
 * gets every event instead of sharing them. A new group starts at the newest event ("latest"):
 * the state before that comes from Redis.
 *
 * <p>Offsets are committed by Spring after the method returns, that is, after the batch is in the
 * map (at-least-once; doing it twice changes nothing).
 */
@Component("kafkaFeed")
@ConditionalOnProperty(name = "skystream.api.live.enabled", havingValue = "true", matchIfMissing = true)
class KafkaFeed {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaFeed.class);

    private final LiveHub hub;
    private final LiveMetrics metrics;
    private final String groupId;

    KafkaFeed(LiveHub hub, LiveMetrics metrics, LiveProperties props) {
        this.hub = hub;
        this.metrics = metrics;
        this.groupId = "skystream-api-" + (props.instanceId().isBlank()
                ? UUID.randomUUID().toString().substring(0, 8) : props.instanceId());
    }

    /** Read by the annotations below. */
    public String getGroupId() {
        return groupId;
    }

    @KafkaListener(topics = "positions.v1", groupId = "#{__listener.groupId}", batch = "true",
            properties = "auto.offset.reset=latest")
    void positions(List<String> events) {
        handle("positions.v1", events, Position.class, hub::onPosition);
    }

    @KafkaListener(topics = "alerts.v1", groupId = "#{__listener.groupId}", batch = "true",
            properties = "auto.offset.reset=latest")
    void alerts(List<String> events) {
        handle("alerts.v1", events, Alert.class, hub::onAlert);
    }

    private <T> void handle(String topic, List<String> events, Class<T> type, Consumer<T> sink) {
        for (String json : events) {
            T event;
            try {
                event = Protocol.event(json, type);
            } catch (RuntimeException e) {
                // One bad event must not stop the stream. The db-writer keeps it in positions.dlq.
                metrics.badEvent(topic);
                LOG.warn("ignored an invalid event on {}: {}", topic, firstLine(e));
                continue;
            }
            sink.accept(event);
        }
    }

    private static String firstLine(RuntimeException e) {
        return String.valueOf(e.getMessage()).lines().findFirst().orElse("");
    }
}
