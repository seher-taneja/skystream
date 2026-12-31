package dev.skystream.api.live;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.Collection;

/** What is measured about live updates. Percentiles come from histograms, never from averages. */
final class LiveMetrics {

    static final String CLIENTS = "skystream_api_live_clients";
    static final String AIRCRAFT = "skystream_api_live_aircraft";
    static final String MESSAGES = "skystream_api_live_messages";
    static final String SKIPPED = "skystream_api_live_skipped_ticks";
    static final String DISCONNECTS = "skystream_api_live_forced_disconnects";
    static final String BAD_EVENTS = "skystream_api_live_bad_events";
    static final String SERVER_DELAY = "skystream_api_live_server_delay";
    static final String BROWSER_DELAY = "skystream_api_live_browser_delay";
    static final String PING = "skystream_api_live_ping_round_trip";

    private final MeterRegistry registry;
    private final Timer serverDelay;
    private final Timer browserDelay;
    private final Timer ping;
    private final Counter skipped;

    LiveMetrics(MeterRegistry registry) {
        this.registry = registry;
        // t_sent minus t_received: SkyStream's own delay, without the source's polling interval.
        this.serverDelay = histogram(SERVER_DELAY);
        // t_received to arrival in the browser, as the browsers measured it (a sample).
        this.browserDelay = histogram(BROWSER_DELAY);
        this.ping = histogram(PING);
        this.skipped = registry.counter(SKIPPED);
    }

    private Timer histogram(String name) {
        return Timer.builder(name)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofMillis(1))
                .maximumExpectedValue(Duration.ofSeconds(60))
                .register(registry);
    }

    void watch(Collection<?> clients, LiveMap map) {
        Gauge.builder(CLIENTS, clients, Collection::size).register(registry);
        Gauge.builder(AIRCRAFT, map, LiveMap::size).register(registry);
    }

    void sent(String type) {
        registry.counter(MESSAGES, "type", type).increment();
    }

    void serverDelay(Duration delay) {
        serverDelay.record(delay);
    }

    void browserDelay(Duration delay) {
        browserDelay.record(delay);
    }

    void ping(Duration roundTrip) {
        ping.record(roundTrip);
    }

    /** A browser had changes waiting but was still busy taking the previous message. */
    void skippedTick() {
        skipped.increment();
    }

    void disconnected(ClientSender.CloseReason reason) {
        registry.counter(DISCONNECTS, "reason", reason.name().toLowerCase()).increment();
    }

    void badEvent(String topic) {
        registry.counter(BAD_EVENTS, "topic", topic).increment();
    }
}
