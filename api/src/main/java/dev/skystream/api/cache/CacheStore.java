package dev.skystream.api.cache;

import java.time.Duration;

/** Where cached text lives. Redis in production; a fake in the unit tests. */
public interface CacheStore {

    /** The cached text, or null when the key is absent. Throws when the store is unreachable. */
    String get(String key);

    void put(String key, String value, Duration ttl);
}
