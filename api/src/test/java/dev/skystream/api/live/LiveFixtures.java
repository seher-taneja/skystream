package dev.skystream.api.live;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Shared test helpers: events, a hand-moved clock and a browser that can be made slow. */
final class LiveFixtures {

    static final Instant T0 = Instant.parse("2026-12-30T12:00:00Z");
    static final GeoBox AUSTIN = GeoBox.of(-98.5, 29.5, -96.5, 31.0, 10);
    static final JsonMapper JSON = JsonMapper.builder().build();

    private LiveFixtures() {}

    static Position position(String icao24, double lat, double lon, Instant time) {
        return position(icao24, "TST123", lat, lon, time, time);
    }

    static Position position(String icao24, String callsign, double lat, double lon, Instant time,
            Instant received) {
        return new Position(1, icao24, callsign, "opensky", "adsb", lat, lon, 3000, null, 168.4, 176.0,
                -750, false, "4271", time.toString(), received.toString());
    }

    static Alert alert(int number, String status, Instant updated) {
        String icao24 = String.format("%06x", number);
        return new Alert(1, "holding." + icao24 + ".20261230T120000Z", "holding", "low", status, icao24,
                null, T0.toString(), updated.toString(), null, 30.2, -97.7, "Test alert.");
    }

    static LiveProperties props(int alertQueue) {
        return new LiveProperties(false, "test", 250, 15, 30, 360, alertQueue, 4096, 10_000,
                1 << 20, List.of());
    }

    static final class TestClock extends Clock {
        private volatile Instant now = T0;

        void advance(Duration d) {
            now = now.plus(d);
        }

        @Override public Instant instant() {
            return now;
        }

        @Override public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override public Clock withZone(ZoneId zone) {
            return this;
        }
    }

    /** Keeps every message it is sent. While frozen, a send blocks, like a full socket. */
    static final class FakeBrowser implements ClientSender {
        final List<JsonNode> received = new CopyOnWriteArrayList<>();
        final CountDownLatch stuck = new CountDownLatch(1);
        volatile CountDownLatch gate = new CountDownLatch(0);
        volatile long sendingForMs;
        volatile CloseReason closed;
        volatile boolean broken;

        void freeze() {
            gate = new CountDownLatch(1);
        }

        void thaw() {
            gate.countDown();
        }

        @Override public void send(String json) throws IOException {
            if (broken) {
                throw new IOException("connection reset");
            }
            if (gate.getCount() > 0) {
                stuck.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
            received.add(JSON.readTree(json));
        }

        @Override public long sendingForMs() {
            return sendingForMs;
        }

        @Override public void close(CloseReason reason) {
            closed = reason;
        }

        List<JsonNode> ofType(String type) {
            return received.stream().filter(m -> m.path("type").stringValue().equals(type)).toList();
        }

        List<String> types() {
            return received.stream().map(m -> m.path("type").stringValue()).toList();
        }
    }

    static List<String> ids(JsonNode aircraft) {
        return aircraft.valueStream().map(a -> a.path("icao24").stringValue()).sorted().toList();
    }
}
