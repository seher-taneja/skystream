package dev.skystream.api.live;

import dev.skystream.api.cache.CircuitBreaker;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import dev.skystream.api.store.LiveState;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads a map view from Redis into the live map, so a browser sees aircraft at once even when this
 * API has just started and has heard nothing from Kafka yet. The map's own rule (newer wins)
 * settles any difference.
 */
final class RedisSnapshotSource implements SnapshotSource {

    private static final Logger LOG = LoggerFactory.getLogger(RedisSnapshotSource.class);

    private final LiveState redis;
    private final CircuitBreaker breaker;
    private final int limit;

    RedisSnapshotSource(LiveState redis, CircuitBreaker breaker, int limit) {
        this.redis = redis;
        this.breaker = breaker;
        this.limit = limit;
    }

    @Override
    public void fill(LiveMap map, GeoBox box) {
        if (!breaker.allowRequest()) {
            return; // Redis is known to be down: the live map answers alone
        }
        List<Position> found;
        try {
            found = redis.inBox(box, limit);
        } catch (RuntimeException e) {
            breaker.onFailure();
            LOG.warn("Redis snapshot failed, using the live map only: {}", e.toString());
            return;
        }
        breaker.onSuccess();
        found.forEach(map::fill);
    }
}
