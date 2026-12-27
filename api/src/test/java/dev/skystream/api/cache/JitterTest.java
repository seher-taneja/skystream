package dev.skystream.api.cache;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;

class JitterTest {

    @Test
    void adds_between_zero_and_the_jitter_to_the_base() {
        Duration base = Duration.ofSeconds(15);
        assertThat(Jitter.ttl(base, 5, bound -> 0)).isEqualTo(Duration.ofSeconds(15));
        assertThat(Jitter.ttl(base, 5, bound -> bound - 1)).isEqualTo(Duration.ofSeconds(20));
    }

    @Test
    void the_random_source_is_asked_for_jitter_plus_one_so_the_top_value_is_possible() {
        int[] asked = new int[1];
        Jitter.ttl(Duration.ofSeconds(20), 5, bound -> {
            asked[0] = bound;
            return 0;
        });
        assertThat(asked[0]).isEqualTo(6);
    }

    @Test
    void zero_jitter_means_exactly_the_base_and_never_asks_for_a_random_number() {
        assertThat(Jitter.ttl(Duration.ofSeconds(20), 0, bound -> {
            throw new AssertionError("must not be called");
        })).isEqualTo(Duration.ofSeconds(20));
    }

    @Test
    void real_random_values_stay_in_range_and_actually_vary() {
        java.util.Set<Long> seen = new java.util.HashSet<>();
        for (int i = 0; i < 500; i++) {
            long s = Jitter.ttl(Duration.ofSeconds(15), 5,
                    bound -> ThreadLocalRandom.current().nextInt(bound)).toSeconds();
            assertThat(s).isBetween(15L, 20L);
            seen.add(s);
        }
        assertThat(seen.size()).isGreaterThanOrEqualTo(4);
    }
}
