package dev.skystream.api.cache;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** An in-memory CacheStore that counts calls and can be told to fail. */
class FakeStore implements CacheStore {

    final Map<String, String> data = new HashMap<>();
    final Map<String, Duration> ttls = new HashMap<>();
    final AtomicInteger calls = new AtomicInteger();
    volatile boolean failing;

    @Override
    public synchronized String get(String key) {
        calls.incrementAndGet();
        if (failing) {
            throw new IllegalStateException("Redis is down");
        }
        return data.get(key);
    }

    @Override
    public synchronized void put(String key, String value, Duration ttl) {
        calls.incrementAndGet();
        if (failing) {
            throw new IllegalStateException("Redis is down");
        }
        data.put(key, value);
        ttls.put(key, ttl);
    }
}
