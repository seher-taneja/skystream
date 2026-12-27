package dev.skystream.api.cache;

import java.time.Duration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** Cached strings in Redis, one key each, with an expiry. */
@Component
class RedisCacheStore implements CacheStore {

    private final StringRedisTemplate redis;

    RedisCacheStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public String get(String key) {
        return redis.opsForValue().get(key);
    }

    @Override
    public void put(String key, String value, Duration ttl) {
        redis.opsForValue().set(key, value, ttl);
    }
}
