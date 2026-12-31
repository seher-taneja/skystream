package dev.skystream.api.live;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import dev.skystream.api.service.InvalidRequestException;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** The JSON messages of WS /ws/live (docs/design.md, "Decision: live updates over WebSocket"). */
final class Protocol {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static final int MAX_DELAYS = 20;
    private static final int MAX_DELAY_MS = 600_000;

    private Protocol() {}

    // ---- browser to server ----------------------------------------------------------------

    sealed interface ClientMessage permits Viewport, Pong, Delays {}

    record Viewport(GeoBox box) implements ClientMessage {}

    /** The browser returns the server_time of a ping, unchanged. */
    record Pong(Instant serverTime) implements ClientMessage {}

    /** How old reports were (t_received to arrival, in ms) when they reached the browser. */
    record Delays(List<Duration> delays) implements ClientMessage {}

    /** @throws InvalidRequestException with a message the browser's developer can act on */
    static ClientMessage parse(String text, double maxBoxDegrees) {
        JsonNode root;
        try {
            root = JSON.readTree(text);
        } catch (JacksonException e) {
            throw new InvalidRequestException("the message is not valid JSON");
        }
        String type = textOf(root.path("type"));
        return switch (type) {
            case "viewport" -> viewport(root.path("bbox"), maxBoxDegrees);
            case "pong" -> pong(root.path("server_time"));
            case "delays" -> delays(root.path("delays_ms"));
            default -> throw new InvalidRequestException("type must be viewport, pong or delays");
        };
    }

    private static Viewport viewport(JsonNode bbox, double maxBoxDegrees) {
        if (!bbox.isArray() || bbox.size() != 4) {
            throw new InvalidRequestException(
                    "bbox must be an array of four numbers: [minLon,minLat,maxLon,maxLat]");
        }
        double[] v = new double[4];
        for (int i = 0; i < 4; i++) {
            if (!bbox.get(i).isNumber()) {
                throw new InvalidRequestException("bbox must contain only numbers");
            }
            v[i] = bbox.get(i).doubleValue();
        }
        return new Viewport(GeoBox.of(v[0], v[1], v[2], v[3], maxBoxDegrees));
    }

    private static Pong pong(JsonNode serverTime) {
        try {
            return new Pong(Instant.parse(textOf(serverTime)));
        } catch (DateTimeParseException e) {
            throw new InvalidRequestException("server_time must be the value from the ping");
        }
    }

    private static Delays delays(JsonNode values) {
        if (!values.isArray() || values.isEmpty() || values.size() > MAX_DELAYS) {
            throw new InvalidRequestException(
                    "delays_ms must be an array of 1 to " + MAX_DELAYS + " numbers");
        }
        List<Duration> delays = new ArrayList<>();
        for (JsonNode value : values) {
            double ms = value.isNumber() ? value.doubleValue() : Double.NaN;
            if (!(ms >= 0 && ms <= MAX_DELAY_MS)) { // also refuses NaN
                throw new InvalidRequestException(
                        "delays_ms must be numbers from 0 to " + MAX_DELAY_MS);
            }
            delays.add(Duration.ofNanos((long) (ms * 1_000_000)));
        }
        return new Delays(delays);
    }

    private static String textOf(JsonNode node) {
        return node.isString() ? node.stringValue() : "";
    }

    // ---- server to browser ----------------------------------------------------------------

    @JsonPropertyOrder({"type", "aircraft", "server_time"})
    private record Snapshot(
            @JsonProperty("type") String type,
            @JsonProperty("aircraft") List<Position> aircraft,
            @JsonProperty("server_time") String serverTime) {}

    /**
     * @param filled upserts that came from Redis instead of the live stream (left out when there
     *               are none); the browser must not measure a delay for these old states
     */
    @JsonPropertyOrder({"type", "upserts", "removes", "filled", "server_time"})
    private record Delta(
            @JsonProperty("type") String type,
            @JsonProperty("upserts") List<Position> upserts,
            @JsonProperty("removes") List<String> removes,
            @JsonProperty("filled") @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> filled,
            @JsonProperty("server_time") String serverTime) {}

    private record AlertMessage(
            @JsonProperty("type") String type, @JsonProperty("alert") Alert alert) {}

    private record Ping(
            @JsonProperty("type") String type,
            @JsonProperty("server_time") String serverTime,
            @JsonProperty("round_trip_ms") @JsonInclude(JsonInclude.Include.NON_NULL)
                    Double roundTripMs) {}

    private record ErrorMessage(
            @JsonProperty("type") String type, @JsonProperty("message") String message) {}

    /** Milliseconds: all a browser's clock can use. */
    private static String time(Instant t) {
        return t.truncatedTo(ChronoUnit.MILLIS).toString();
    }

    static String snapshot(List<Position> aircraft, Instant now) {
        return JSON.writeValueAsString(new Snapshot("snapshot", aircraft, time(now)));
    }

    static String delta(List<Position> upserts, List<String> removes, List<String> filled,
            Instant now) {
        return JSON.writeValueAsString(new Delta("delta", upserts, removes, filled, time(now)));
    }

    static String alert(Alert alert) {
        return JSON.writeValueAsString(new AlertMessage("alert", alert));
    }

    /**
     * @param lastRoundTrip how long the previous ping took there and back, or null before the first
     *                      answer; the browser needs it to work out its clock offset
     */
    static String ping(Instant now, Duration lastRoundTrip) {
        return JSON.writeValueAsString(new Ping("ping", time(now),
                lastRoundTrip == null ? null : lastRoundTrip.toNanos() / 1e6));
    }

    static String error(String message) {
        return JSON.writeValueAsString(new ErrorMessage("error", message));
    }

    // ---- Kafka events (the same JSON library and records) -----------------------------------

    /** Throws a RuntimeException when the text is not a valid event of that type. */
    static <T> T event(String json, Class<T> type) {
        return JSON.readValue(json, type);
    }
}
