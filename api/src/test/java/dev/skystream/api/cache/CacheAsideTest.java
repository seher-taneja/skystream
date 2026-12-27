package dev.skystream.api.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.skystream.api.model.Track;
import dev.skystream.api.model.TrackPoint;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CacheAsideTest {

    private static final Duration BASE = Duration.ofSeconds(15);

    private final FakeStore store = new FakeStore();
    private final MutableClock clock = new MutableClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final AtomicInteger loads = new AtomicInteger();

    private CacheAside cache(boolean enabled) {
        CacheProperties props = new CacheProperties(enabled, 15, 20, 5, 3, 10, 15);
        CircuitBreaker breaker = new CircuitBreaker(3, Duration.ofSeconds(10),
                Duration.ofSeconds(15), clock);
        return new CacheAside(store, breaker, new SingleFlight(), new CacheMetrics(registry), props);
    }

    private Track load() {
        loads.incrementAndGet();
        return new Track("a1b2c3", 30, false, List.of(
                new TrackPoint("2026-12-25T12:00:00Z", 30.1, -97.6, 3200, 168.4, 176.0, -750, false)));
    }

    private double count(String result) {
        return registry.counter("skystream_api_cache_requests", "endpoint", "track",
                "result", result).count();
    }

    private Track get(CacheAside cache) {
        return cache.get("track", "cache:track:a1b2c3:30", Track.class, BASE, this::load);
    }

    @Test
    void the_first_call_loads_and_the_second_is_a_hit_without_loading() {
        CacheAside cache = cache(true);
        Track first = get(cache);
        Track second = get(cache);
        assertThat(loads.get()).isEqualTo(1);
        assertThat(second).isEqualTo(first);
        assertThat(count("miss")).isEqualTo(1.0);
        assertThat(count("hit")).isEqualTo(1.0);
    }

    @Test
    void the_expiry_is_the_base_plus_zero_to_five_seconds() {
        get(cache(true));
        long seconds = store.ttls.get("cache:track:a1b2c3:30").toSeconds();
        assertThat(seconds).isBetween(15L, 20L);
    }

    @Test
    void a_cached_value_that_cannot_be_read_is_reloaded_and_replaced() {
        store.data.put("cache:track:a1b2c3:30", "{not json");
        get(cache(true));
        assertThat(loads.get()).isEqualTo(1);
        assertThat(store.data.get("cache:track:a1b2c3:30")).contains("a1b2c3");
    }

    @Test
    void with_the_cache_switched_off_redis_is_never_touched() {
        CacheAside cache = cache(false);
        get(cache);
        get(cache);
        assertThat(store.calls.get()).isEqualTo(0);
        assertThat(loads.get()).isEqualTo(2);
        assertThat(count("bypass")).isEqualTo(2.0);
    }

    @Test
    void when_redis_fails_the_answer_still_comes_from_the_database() {
        store.failing = true;
        CacheAside cache = cache(true);
        Track track = get(cache);
        assertThat(track.icao24()).isEqualTo("a1b2c3");
        assertThat(count("error")).isEqualTo(1.0);
        assertThat(registry.counter("skystream_api_cache_fallbacks", "endpoint", "track").count())
                .isEqualTo(1.0);
    }

    @Test
    void after_repeated_failures_the_breaker_stops_calling_redis() {
        store.failing = true;
        CacheAside cache = cache(true);
        for (int i = 0; i < 10; i++) {
            get(cache);
        }
        int callsWhileOpen = store.calls.get();
        // 3 failed reads opened it (each failed read is followed by a read inside the flight;
        // the breaker has opened by then), so the count must stop growing
        for (int i = 0; i < 10; i++) {
            get(cache);
        }
        assertThat(store.calls.get()).isEqualTo(callsWhileOpen);
        assertThat(loads.get()).isEqualTo(20); // every request was still answered
        assertThat(count("bypass")).isGreaterThanOrEqualTo(10.0);
    }

    @Test
    void when_redis_comes_back_the_breaker_closes_and_caching_resumes() {
        store.failing = true;
        CacheAside cache = cache(true);
        for (int i = 0; i < 5; i++) {
            get(cache);
        }
        store.failing = false;
        clock.advance(Duration.ofSeconds(16)); // longer than the open time: one probe is allowed
        get(cache);
        int loadsBefore = loads.get();
        get(cache); // now a hit
        assertThat(loads.get()).isEqualTo(loadsBefore);
        assertThat(count("hit")).isGreaterThanOrEqualTo(1.0);
    }

    @Test
    void a_failing_loader_throws_and_nothing_is_cached() {
        CacheAside cache = cache(true);
        assertThatThrownBy(() -> cache.get("track", "k", Track.class, BASE, () -> {
            throw new IllegalStateException("database down");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(store.data).isEmpty();
    }
}
