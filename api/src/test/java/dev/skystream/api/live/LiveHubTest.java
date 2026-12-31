package dev.skystream.api.live;

import static dev.skystream.api.live.LiveFixtures.T0;
import static dev.skystream.api.live.LiveFixtures.alert;
import static dev.skystream.api.live.LiveFixtures.ids;
import static dev.skystream.api.live.LiveFixtures.position;
import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.live.LiveFixtures.FakeBrowser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** The rules of live updates, without Spring, Kafka or a network. */
class LiveHubTest {

    private static final String VIEW = "{\"type\":\"viewport\",\"bbox\":[-98.5,29.5,-96.5,31.0]}";

    private final LiveFixtures.TestClock clock = new LiveFixtures.TestClock();
    private final LiveMap map = new LiveMap(clock, Duration.ofMinutes(6));
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

    /** Runs flushes in the calling thread: when tick() returns, everything has been sent. */
    private final LiveHub hub = hub(Runnable::run, 100);

    private LiveHub hub(java.util.concurrent.Executor executor, int alertQueue) {
        return new LiveHub(map, (m, box) -> {}, new LiveMetrics(registry), clock, executor,
                LiveFixtures.props(alertQueue), 10.0);
    }

    @AfterEach
    void stop() {
        threads.shutdownNow();
    }

    private FakeBrowser browser(LiveHub on) {
        FakeBrowser browser = new FakeBrowser();
        on.onMessage(on.connect(browser), VIEW);
        on.tick();
        return browser;
    }

    private static JsonNode last(FakeBrowser b, String type) {
        return b.ofType(type).getLast();
    }

    // ---- views ----------------------------------------------------------------------------

    @Test
    void a_viewport_receives_only_aircraft_inside_it() {
        hub.onPosition(position("a00001", 30.2, -97.7, T0));
        hub.onPosition(position("b00001", 40.0, -80.0, T0));
        FakeBrowser b = browser(hub);
        assertThat(ids(last(b, "snapshot").path("aircraft"))).containsExactly("a00001");

        hub.onPosition(position("a00002", 30.3, -97.7, T0));
        hub.onPosition(position("b00002", 40.1, -80.0, T0));
        hub.tick();
        assertThat(ids(last(b, "delta").path("upserts"))).containsExactly("a00002"); // not a00001 again
    }

    @Test
    void nothing_is_sent_when_nothing_changed_in_view() {
        FakeBrowser b = browser(hub);
        hub.tick();
        hub.onPosition(position("b00001", 40.0, -80.0, T0));
        hub.tick();
        assertThat(b.types()).containsExactly("snapshot");
    }

    @Test
    void many_updates_to_one_aircraft_within_a_tick_arrive_as_one() {
        FakeBrowser b = browser(hub);
        for (int i = 0; i < 50; i++) {
            hub.onPosition(position("a00001", 30.0 + i / 100.0, -97.7, T0.plusSeconds(i)));
        }
        hub.tick();
        assertThat(b.ofType("delta")).hasSize(1);
        JsonNode upserts = last(b, "delta").path("upserts");
        assertThat(upserts.size()).isEqualTo(1);
        assertThat(upserts.get(0).path("lat").doubleValue()).isEqualTo(30.49);
    }

    @Test
    void leaving_the_view_is_a_remove_and_entering_it_an_upsert() {
        hub.onPosition(position("a00001", 30.2, -97.7, T0));
        FakeBrowser b = browser(hub);
        hub.onPosition(position("a00001", 32.0, -97.7, T0.plusSeconds(1)));
        hub.tick();
        assertThat(last(b, "delta").path("removes").get(0).stringValue()).isEqualTo("a00001");
        assertThat(last(b, "delta").path("upserts").size()).isZero();
        hub.onPosition(position("a00001", 30.9, -97.7, T0.plusSeconds(2)));
        hub.tick();
        assertThat(ids(last(b, "delta").path("upserts"))).containsExactly("a00001");
    }

    @Test
    void an_expired_aircraft_is_a_remove() {
        hub.onPosition(position("a00001", 30.2, -97.7, T0));
        FakeBrowser b = browser(hub);
        clock.advance(Duration.ofMinutes(7));
        hub.expire();
        hub.tick();
        assertThat(last(b, "delta").path("removes").get(0).stringValue()).isEqualTo("a00001");
    }

    @Test
    void moving_the_map_gives_a_new_snapshot_of_the_last_view_only() {
        hub.onPosition(position("b00001", 40.0, -80.0, T0));
        FakeBrowser b = new FakeBrowser();
        LiveClient client = hub.connect(b);
        hub.onMessage(client, VIEW);
        hub.onMessage(client, "{\"type\":\"viewport\",\"bbox\":[-81,39,-79,41]}");
        hub.tick();
        assertThat(b.types()).containsExactly("snapshot");
        assertThat(ids(last(b, "snapshot").path("aircraft"))).containsExactly("b00001");
    }

    @Test
    void the_snapshot_includes_what_only_redis_knows() {
        LiveHub withRedis = new LiveHub(map, (m, box) -> m.fill(position("a00009", 30.2, -97.7, T0)),
                new LiveMetrics(registry), clock, Runnable::run, LiveFixtures.props(100), 10.0);
        FakeBrowser b = browser(withRedis);
        assertThat(ids(last(b, "snapshot").path("aircraft"))).containsExactly("a00009");
        withRedis.onPosition(position("a00001", 30.3, -97.7, T0));
        withRedis.tick();
        assertThat(last(b, "delta").path("removes").size()).isZero(); // it is not taken away again
    }

    // ---- slow browsers --------------------------------------------------------------------

    @Test
    void a_slow_browser_skips_old_positions_gets_every_alert_and_slows_nobody() throws Exception {
        LiveHub real = hub(threads, 100);
        FakeBrowser slow = new FakeBrowser();
        FakeBrowser fast = new FakeBrowser();
        real.onMessage(real.connect(slow), VIEW);
        real.onMessage(real.connect(fast), VIEW);
        real.tick();
        waitFor(() -> slow.ofType("snapshot").size() == 1 && fast.ofType("snapshot").size() == 1);

        slow.freeze();
        for (int i = 1; i <= 20; i++) {
            int n = i;
            real.onPosition(position("a00001", 30.0 + i / 100.0, -97.7, T0.plusSeconds(i)));
            real.onAlert(alert(i, "open", T0));
            // Keep ticking, as the real scheduler does: one tick may find a browser that has its
            // message but whose flush has not quite ended, and then the next tick serves it.
            waitFor(() -> {
                real.tick();
                return fast.ofType("delta").size() == n && fast.ofType("alert").size() == n
                        && slow.stuck.getCount() == 0;
            });
        }
        assertThat(slow.received).hasSize(1); // still only the snapshot, while fast got all 20
        assertThat(registry.counter(LiveMetrics.SKIPPED).count()).isGreaterThanOrEqualTo(19);

        slow.thaw();
        waitFor(() -> {
            real.tick();
            return slow.ofType("alert").size() == 20 && !slow.ofType("delta").isEmpty()
                    && latitude(slow) == 30.2;
        });
        assertThat(fast.ofType("delta")).hasSize(20); // the extra ticks sent nothing twice
        assertThat(slow.ofType("delta")).hasSizeLessThanOrEqualTo(2); // caught up, not replayed
        assertThat(slow.ofType("alert").stream()
                .map(m -> m.path("alert").path("icao24").stringValue()).toList())
                .isEqualTo(java.util.stream.IntStream.rangeClosed(1, 20)
                        .mapToObj(i -> String.format("%06x", i)).toList()); // all, in order
    }

    private static double latitude(FakeBrowser b) {
        return last(b, "delta").path("upserts").get(0).path("lat").doubleValue();
    }

    @Test
    void a_browser_stuck_too_long_is_disconnected() throws Exception {
        LiveHub real = hub(threads, 100);
        FakeBrowser b = new FakeBrowser();
        b.freeze();
        real.onMessage(real.connect(b), VIEW);
        real.tick();
        assertThat(b.stuck.await(5, TimeUnit.SECONDS)).isTrue();
        real.onPosition(position("a00001", 30.2, -97.7, T0));
        b.sendingForMs = 9_000;
        real.tick();
        assertThat(b.closed).isNull();
        b.sendingForMs = 10_001;
        real.tick();
        waitFor(() -> b.closed == ClientSender.CloseReason.TOO_SLOW);
    }

    @Test
    void too_many_waiting_alerts_disconnect_the_browser_instead_of_losing_one() {
        LiveHub small = hub(Runnable::run, 3);
        FakeBrowser b = browser(small);
        for (int i = 1; i <= 3; i++) {
            small.onAlert(alert(i, "open", T0));
        }
        assertThat(b.closed).isNull();
        small.onAlert(alert(4, "open", T0));
        assertThat(b.closed).isEqualTo(ClientSender.CloseReason.ALERTS_OVERFLOW);
        assertThat(registry.get(LiveMetrics.CLIENTS).gauge().value()).isZero();
    }

    @Test
    void a_broken_connection_is_closed_and_forgotten() {
        FakeBrowser b = browser(hub);
        b.broken = true;
        hub.onPosition(position("a00001", 30.2, -97.7, T0));
        hub.tick();
        assertThat(b.closed).isEqualTo(ClientSender.CloseReason.SEND_FAILED);
        assertThat(registry.get(LiveMetrics.CLIENTS).gauge().value()).isZero();
    }

    // ---- alerts ---------------------------------------------------------------------------

    @Test
    void alerts_come_before_positions_and_do_not_depend_on_the_view() {
        FakeBrowser b = browser(hub);
        FakeBrowser noView = new FakeBrowser();
        hub.connect(noView);
        hub.onPosition(position("a00001", 30.2, -97.7, T0));
        hub.onAlert(alert(1, "open", T0));
        hub.tick();
        assertThat(b.types()).containsExactly("snapshot", "alert", "delta");
        assertThat(noView.types()).containsExactly("alert");
        assertThat(last(b, "alert").path("alert").path("alert_id").stringValue())
                .isEqualTo("holding.000001.20261230T120000Z");
    }

    @Test
    void alerts_published_again_after_a_detector_restart_are_not_sent_again() {
        FakeBrowser b = browser(hub);
        hub.onAlert(alert(1, "open", T0));
        hub.onAlert(alert(1, "updated", T0.plusSeconds(60)));
        hub.onAlert(alert(1, "closed", T0.plusSeconds(60)));
        // the detectors replay the last 15 minutes
        hub.onAlert(alert(1, "open", T0));
        hub.onAlert(alert(1, "updated", T0.plusSeconds(60)));
        hub.onAlert(alert(1, "closed", T0.plusSeconds(60)));
        hub.tick();
        assertThat(b.ofType("alert").stream()
                .map(m -> m.path("alert").path("status").stringValue()).toList())
                .isEqualTo(List.of("open", "updated", "closed"));
    }

    // ---- measurements and bad input -------------------------------------------------------

    @Test
    void the_server_delay_is_recorded_from_received_to_sent() {
        browser(hub);
        hub.onPosition(position("a00001", "TST123", 30.2, -97.7, T0.minusSeconds(40), T0));
        clock.advance(Duration.ofMillis(180));
        hub.tick();
        var timer = registry.get(LiveMetrics.SERVER_DELAY).timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(180);
    }

    @Test
    void a_pong_gives_the_round_trip_time_and_an_impossible_one_is_ignored() {
        FakeBrowser b = new FakeBrowser();
        LiveClient client = hub.connect(b);
        hub.pingAll();
        hub.tick();
        String sent = last(b, "ping").path("server_time").stringValue();
        clock.advance(Duration.ofMillis(35));
        hub.onMessage(client, "{\"type\":\"pong\",\"server_time\":\"" + sent + "\"}");
        hub.onMessage(client, "{\"type\":\"pong\",\"server_time\":\"2027-06-01T00:00:00Z\"}");
        hub.onMessage(client, "{\"type\":\"pong\",\"server_time\":\"2020-01-01T00:00:00Z\"}");
        var timer = registry.get(LiveMetrics.PING).timer();
        assertThat(timer.count()).isEqualTo(1);
        assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(35);

        assertThat(last(b, "ping").has("round_trip_ms")).isFalse(); // the first ping had none to tell
        hub.pingAll();
        hub.tick();
        assertThat(last(b, "ping").path("round_trip_ms").doubleValue()).isEqualTo(35.0);
    }

    @Test
    void browser_delays_are_recorded_in_their_own_histogram() {
        LiveClient client = hub.connect(new FakeBrowser());
        hub.onMessage(client, "{\"type\":\"delays\",\"delays_ms\":[120, 80.5]}");
        var timer = registry.get(LiveMetrics.BROWSER_DELAY).timer();
        assertThat(timer.count()).isEqualTo(2);
        assertThat(timer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(200.5);
    }

    @Test
    void states_filled_in_from_redis_are_marked_so_browsers_do_not_measure_them() {
        FakeBrowser b = browser(hub);
        map.fill(position("a00001", 30.2, -97.7, T0));
        hub.onPosition(position("a00002", 30.3, -97.7, T0));
        hub.tick();
        assertThat(ids(last(b, "delta").path("upserts"))).containsExactly("a00001", "a00002");
        assertThat(last(b, "delta").path("filled").size()).isEqualTo(1);
        assertThat(last(b, "delta").path("filled").get(0).stringValue()).isEqualTo("a00001");
        hub.onPosition(position("a00002", 30.4, -97.7, T0.plusSeconds(5)));
        hub.tick();
        assertThat(last(b, "delta").has("filled")).isFalse();
    }

    @Test
    void bad_messages_get_an_error_and_the_connection_stays_open() {
        FakeBrowser b = new FakeBrowser();
        LiveClient client = hub.connect(b);
        for (String bad : List.of("not json", "[]", "null", "{}", "{\"type\":\"hello\"}",
                "{\"type\":\"viewport\"}",
                "{\"type\":\"viewport\",\"bbox\":[1,2,3]}",
                "{\"type\":\"viewport\",\"bbox\":[1,2,\"3\",4]}",
                "{\"type\":\"viewport\",\"bbox\":[1e999,0,1,1]}",
                "{\"type\":\"viewport\",\"bbox\":[-100,0,100,50]}",
                "{\"type\":\"pong\",\"server_time\":\"yesterday\"}",
                "{\"type\":\"delays\"}",
                "{\"type\":\"delays\",\"delays_ms\":[]}",
                "{\"type\":\"delays\",\"delays_ms\":[-1]}",
                "{\"type\":\"delays\",\"delays_ms\":[1e999]}",
                "{\"type\":\"delays\",\"delays_ms\":[\"5\"]}",
                "{\"type\":\"delays\",\"delays_ms\":[" + "1,".repeat(20) + "1]}")) {
            int before = b.ofType("error").size();
            hub.onMessage(client, bad);
            hub.tick();
            assertThat(b.ofType("error")).as(bad).hasSize(before + 1);
        }
        assertThat(b.closed).isNull();
        hub.onMessage(client, VIEW);
        hub.tick();
        assertThat(b.ofType("snapshot")).hasSize(1);
    }

    private static void waitFor(java.util.function.BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("waited 5 s").isLessThan(deadline);
            Thread.sleep(2);
        }
    }
}
