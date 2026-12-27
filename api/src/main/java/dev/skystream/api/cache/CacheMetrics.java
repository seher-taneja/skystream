package dev.skystream.api.cache;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Counters for the cache, per endpoint (Prometheus names skystream_api_cache_requests_total and
 * skystream_api_cache_fallbacks_total).
 *
 * <p>result: hit (served from Redis), miss (not in Redis, loaded from the database), bypass
 * (cache off or breaker open, Redis not used), error (Redis failed, database used).
 */
@Component
public class CacheMetrics {

    private final MeterRegistry registry;

    public CacheMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    void result(String endpoint, String result) {
        registry.counter("skystream_api_cache_requests", "endpoint", endpoint, "result", result)
                .increment();
    }

    /** The answer came from the database because Redis could not be used. */
    void fallback(String endpoint) {
        registry.counter("skystream_api_cache_fallbacks", "endpoint", endpoint).increment();
    }
}
