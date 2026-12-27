package dev.skystream.api.cache;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Cache-aside: look in the cache first; on a miss load from the database (one load per key at a
 * time, see SingleFlight) and put the result in the cache with a short expiry.
 *
 * <p>Redis is an optimisation, never a requirement: if the cache is switched off, the breaker is
 * open or Redis fails, the answer comes from the database.
 */
@Component
public class CacheAside {

    private static final Logger log = LoggerFactory.getLogger(CacheAside.class);

    private enum Status { FOUND, MISS, SKIPPED, ERROR }

    private record Fetch(Status status, String json) {}

    private final CacheStore store;
    private final CircuitBreaker breaker;
    private final SingleFlight flight;
    private final CacheMetrics metrics;
    private final CacheProperties props;

    public CacheAside(CacheStore store, CircuitBreaker breaker, SingleFlight flight,
            CacheMetrics metrics, CacheProperties props) {
        this.store = store;
        this.breaker = breaker;
        this.flight = flight;
        this.metrics = metrics;
        this.props = props;
    }

    /**
     * @param endpoint a short name for the metrics, e.g. "track"
     * @param key      the cache key, e.g. cache:track:a1b2c3:30
     * @param baseTtl  the fixed part of the expiry; the jitter is added here
     * @param loader   reads the database; called at most once at a time per key
     */
    public <T> T get(String endpoint, String key, Class<T> type, Duration baseTtl,
            Supplier<T> loader) {
        if (!props.enabled()) {
            metrics.result(endpoint, "bypass"); // cache off: Redis is never touched
            return loader.get();
        }
        Fetch first = fetch(key);
        Optional<T> cached = decode(first, type);
        if (cached.isPresent()) {
            metrics.result(endpoint, "hit");
            return cached.get();
        }
        switch (first.status()) {
            case MISS -> metrics.result(endpoint, "miss");
            case SKIPPED -> {
                metrics.result(endpoint, "bypass");
                metrics.fallback(endpoint);
            }
            case ERROR -> {
                metrics.result(endpoint, "error");
                metrics.fallback(endpoint);
            }
            default -> metrics.result(endpoint, "miss"); // found, but unreadable: reload it
        }
        return flight.run(key, () -> {
            // Another request may have filled the cache while this one was waiting to lead.
            Optional<T> filled = decode(fetch(key), type);
            if (filled.isPresent()) {
                return filled.get();
            }
            T value = loader.get();
            put(key, value, baseTtl);
            return value;
        });
    }

    private Fetch fetch(String key) {
        if (!breaker.allowRequest()) {
            return new Fetch(Status.SKIPPED, null);
        }
        String json;
        try {
            json = store.get(key);
        } catch (RuntimeException e) {
            breaker.onFailure();
            log.warn("Redis read failed for {}: {}", key, e.toString());
            return new Fetch(Status.ERROR, null);
        }
        breaker.onSuccess();
        return json == null ? new Fetch(Status.MISS, null) : new Fetch(Status.FOUND, json);
    }

    private <T> Optional<T> decode(Fetch fetch, Class<T> type) {
        if (fetch.status() != Status.FOUND) {
            return Optional.empty();
        }
        try {
            return Optional.of(JsonCodec.read(fetch.json(), type));
        } catch (RuntimeException e) {
            log.warn("cached value is not readable and is ignored: {}", e.toString());
            return Optional.empty();
        }
    }

    private void put(String key, Object value, Duration baseTtl) {
        if (!breaker.allowRequest()) {
            return;
        }
        try {
            Duration ttl = Jitter.ttl(baseTtl, props.jitterSeconds(),
                    bound -> ThreadLocalRandom.current().nextInt(bound));
            store.put(key, JsonCodec.write(value), ttl);
            breaker.onSuccess();
        } catch (RuntimeException e) {
            breaker.onFailure();
            log.warn("Redis write failed for {}: {}", key, e.toString());
        }
    }
}
