package dev.skystream.api.live;

import static dev.skystream.api.live.LiveFixtures.JSON;
import static dev.skystream.api.live.LiveFixtures.ids;
import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import dev.skystream.api.store.LiveState;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.JsonNode;

/**
 * The real path: a Kafka broker, the listeners, Tomcat and a WebSocket client (the JDK's own).
 * Only Redis is replaced, by one known aircraft. Needs no Docker.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "skystream.api.live.ping-seconds=1"})
@EmbeddedKafka(partitions = 3, topics = {"positions.v1", "alerts.v1"})
@Import(LiveWebSocketIntegrationTest.OneAircraftInRedis.class)
@DirtiesContext
class LiveWebSocketIntegrationTest {

    /** Milliseconds, as the collector writes; the contract refuses nanoseconds. */
    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    @TestConfiguration
    static class OneAircraftInRedis {
        @Bean
        @Primary
        LiveState fakeRedis() {
            return new LiveState() {
                @Override public List<Position> inBox(GeoBox box, int limit) {
                    return List.of(LiveFixtures.position("abc001", 30.1, -97.7,
                            now().minusSeconds(60)));
                }

                @Override public Optional<Position> byIcao24(String icao24) {
                    return Optional.empty();
                }

                @Override public List<Position> byCallsign(String callsign, int limit) {
                    return List.of();
                }
            };
        }
    }

    /** Collects messages; the JDK client delivers long ones in pieces. */
    private static final class Listener implements WebSocket.Listener {
        final BlockingQueue<JsonNode> messages = new LinkedBlockingQueue<>();
        final CompletableFuture<Integer> closed = new CompletableFuture<>();
        private final StringBuilder part = new StringBuilder();

        @Override public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
            part.append(data);
            if (last) {
                messages.add(JSON.readTree(part.toString()));
                part.setLength(0);
            }
            ws.request(1);
            return null;
        }

        @Override public CompletionStage<?> onClose(WebSocket ws, int code, String reason) {
            closed.complete(code);
            return null;
        }

        JsonNode next(String type) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                JsonNode m = messages.poll(1, TimeUnit.SECONDS);
                if (m != null && m.path("type").stringValue().equals(type)) {
                    return m;
                }
            }
            throw new AssertionError("no " + type + " message within 15 s");
        }
    }

    @Value("${local.server.port}") int port;
    @Autowired KafkaTemplate<Object, Object> kafka;
    @Autowired KafkaListenerEndpointRegistry listeners;
    @Autowired MeterRegistry meters;

    private WebSocket connect(Listener listener) {
        return HttpClient.newHttpClient().newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .buildAsync(URI.create("ws://localhost:" + port + "/ws/live"), listener).join();
    }

    @Test
    void a_browser_gets_a_snapshot_then_deltas_alerts_and_pings() throws Exception {
        for (var container : listeners.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3); // the group starts at "latest"
        }
        Listener browser = new Listener();
        WebSocket ws = connect(browser);
        ws.sendText("{\"type\":\"viewport\",\"bbox\":[-98.5,29.5,-96.5,31.0]}", true).join();
        assertThat(ids(browser.next("snapshot").path("aircraft"))).containsExactly("abc001");

        kafka.send("positions.v1", "bad001", "this is not JSON").get(10, TimeUnit.SECONDS);
        Instant now = now();
        kafka.send("positions.v1", "abc002", JSON.writeValueAsString(
                LiveFixtures.position("abc002", 30.3, -97.7, now))).get(10, TimeUnit.SECONDS);
        JsonNode delta = browser.next("delta");
        assertThat(ids(delta.path("upserts"))).containsExactly("abc002");
        assertThat(delta.path("removes").size()).isZero();

        kafka.send("alerts.v1", "000001", JSON.writeValueAsString(
                LiveFixtures.alert(1, "open", now))).get(10, TimeUnit.SECONDS);
        assertThat(browser.next("alert").path("alert").path("kind").stringValue())
                .isEqualTo("holding");

        String serverTime = browser.next("ping").path("server_time").stringValue();
        ws.sendText("{\"type\":\"pong\",\"server_time\":\"" + serverTime + "\"}", true).join();
        ws.sendText("{\"type\":\"viewport\",\"bbox\":[0,0,90,90]}", true).join();
        assertThat(browser.next("error").path("message").stringValue()).contains("at most");

        assertThat(meters.get(LiveMetrics.SERVER_DELAY).timer().count()).isEqualTo(1);
        assertThat(meters.get(LiveMetrics.PING).timer().count()).isEqualTo(1);
        assertThat(meters.get(LiveMetrics.BAD_EVENTS).counter().count()).isEqualTo(1);

        ws.sendClose(WebSocket.NORMAL_CLOSURE, "bye").join();
        browser.closed.get(10, TimeUnit.SECONDS);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (meters.get(LiveMetrics.CLIENTS).gauge().value() > 0) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.sleep(20);
        }
    }

    @Test
    void a_message_over_the_size_limit_closes_the_connection() throws Exception {
        Listener browser = new Listener();
        connect(browser).sendText(" ".repeat(5000), true).join();
        assertThat(browser.closed.get(10, TimeUnit.SECONDS)).isEqualTo(1009); // too big
    }

    @Test
    void compression_is_agreed_and_other_websites_are_refused() throws Exception {
        assertThat(handshake("http://localhost:" + port).toLowerCase())
                .contains(" 101 ").contains("permessage-deflate");
        assertThat(handshake("https://evil.example")).contains(" 403 ");
    }

    /** The JDK client cannot ask for compression, so this sends the opening request by hand. */
    private String handshake(String origin) throws Exception {
        byte[] nonce = new byte[16]; // the protocol wants 16 random bytes; it is not a secret
        ThreadLocalRandom.current().nextBytes(nonce);
        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(10_000);
            socket.getOutputStream().write(("GET /ws/live HTTP/1.1\r\nHost: localhost:" + port
                    + "\r\nOrigin: " + origin + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    + "Sec-WebSocket-Key: " + Base64.getEncoder().encodeToString(nonce)
                    + "\r\nSec-WebSocket-Version: 13\r\n"
                    + "Sec-WebSocket-Extensions: permessage-deflate\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
            var in = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            StringBuilder head = new StringBuilder();
            String line;
            while ((line = in.readLine()) != null && !line.isEmpty()) {
                head.append(line).append('\n');
            }
            return head.toString();
        }
    }
}
