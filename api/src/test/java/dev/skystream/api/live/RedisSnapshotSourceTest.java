package dev.skystream.api.live;

import static dev.skystream.api.live.LiveFixtures.AUSTIN;
import static dev.skystream.api.live.LiveFixtures.T0;
import static dev.skystream.api.live.LiveFixtures.position;
import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.cache.CircuitBreaker;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import dev.skystream.api.store.LiveState;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class RedisSnapshotSourceTest {

    private final LiveFixtures.TestClock clock = new LiveFixtures.TestClock();
    private final LiveMap map = new LiveMap(clock, Duration.ofMinutes(6));
    private int calls;

    private RedisSnapshotSource source(Supplier<List<Position>> answer) {
        LiveState redis = new LiveState() {
            @Override public List<Position> inBox(GeoBox box, int limit) {
                calls++;
                return answer.get();
            }

            @Override public Optional<Position> byIcao24(String icao24) {
                return Optional.empty();
            }

            @Override public List<Position> byCallsign(String callsign, int limit) {
                return List.of();
            }
        };
        return new RedisSnapshotSource(redis, new CircuitBreaker(2, Duration.ofSeconds(10),
                Duration.ofSeconds(15), clock), 5000);
    }

    @Test
    void redis_fills_gaps_but_never_overwrites_something_newer() {
        map.update(position("a00001", 30.9, -97.7, T0));
        source(() -> List.of(position("a00001", 30.1, -97.7, T0.minusSeconds(30)),
                position("a00002", 30.2, -97.7, T0.minusSeconds(30)))).fill(map, AUSTIN);
        assertThat(map.inBox(AUSTIN)).extracting(e -> e.position().lat())
                .containsExactlyInAnyOrder(30.9, 30.2);
    }

    @Test
    void with_redis_down_the_live_map_answers_and_redis_is_left_alone() {
        map.update(position("a00001", 30.9, -97.7, T0));
        RedisSnapshotSource source = source(() -> {
            throw new IllegalStateException("Redis is down");
        });
        for (int i = 0; i < 5; i++) {
            source.fill(map, AUSTIN);
        }
        assertThat(calls).isEqualTo(2); // then the breaker opened
        assertThat(map.inBox(AUSTIN)).hasSize(1);
    }
}
