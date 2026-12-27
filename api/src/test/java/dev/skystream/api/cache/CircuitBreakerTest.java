package dev.skystream.api.cache;

import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.cache.CircuitBreaker.State;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class CircuitBreakerTest {

    private final MutableClock clock = new MutableClock();
    // opens after 3 failures within 10 s, stays open 15 s
    private final CircuitBreaker breaker =
            new CircuitBreaker(3, Duration.ofSeconds(10), Duration.ofSeconds(15), clock);

    private void fail(int times) {
        for (int i = 0; i < times; i++) {
            assertThat(breaker.allowRequest()).isTrue();
            breaker.onFailure();
        }
    }

    @Test
    void starts_closed_and_allows_requests() {
        assertThat(breaker.state()).isEqualTo(State.CLOSED);
        assertThat(breaker.allowRequest()).isTrue();
    }

    @Test
    void opens_after_the_threshold_and_then_refuses_requests() {
        fail(2);
        assertThat(breaker.state()).isEqualTo(State.CLOSED);
        fail(1);
        assertThat(breaker.state()).isEqualTo(State.OPEN);
        assertThat(breaker.allowRequest()).isFalse();
    }

    @Test
    void failures_spread_over_more_than_the_window_do_not_add_up() {
        fail(2);
        clock.advance(Duration.ofSeconds(11));
        fail(2);
        assertThat(breaker.state()).isEqualTo(State.CLOSED);
    }

    @Test
    void a_success_resets_the_count() {
        fail(2);
        breaker.onSuccess();
        fail(2);
        assertThat(breaker.state()).isEqualTo(State.CLOSED);
    }

    @Test
    void stays_open_until_the_open_time_has_passed() {
        fail(3);
        clock.advance(Duration.ofSeconds(14));
        assertThat(breaker.allowRequest()).isFalse();
        clock.advance(Duration.ofSeconds(2));
        assertThat(breaker.allowRequest()).isTrue(); // the probe
        assertThat(breaker.state()).isEqualTo(State.HALF_OPEN);
    }

    @Test
    void only_one_probe_is_allowed_at_a_time() {
        fail(3);
        clock.advance(Duration.ofSeconds(15));
        assertThat(breaker.allowRequest()).isTrue();
        assertThat(breaker.allowRequest()).isFalse();
        assertThat(breaker.allowRequest()).isFalse();
    }

    @Test
    void a_successful_probe_closes_the_breaker() {
        fail(3);
        clock.advance(Duration.ofSeconds(15));
        assertThat(breaker.allowRequest()).isTrue();
        breaker.onSuccess();
        assertThat(breaker.state()).isEqualTo(State.CLOSED);
        assertThat(breaker.allowRequest()).isTrue();
        assertThat(breaker.allowRequest()).isTrue();
    }

    @Test
    void a_failed_probe_opens_the_breaker_again_for_the_full_time() {
        fail(3);
        clock.advance(Duration.ofSeconds(15));
        assertThat(breaker.allowRequest()).isTrue();
        breaker.onFailure();
        assertThat(breaker.state()).isEqualTo(State.OPEN);
        clock.advance(Duration.ofSeconds(14));
        assertThat(breaker.allowRequest()).isFalse();
        clock.advance(Duration.ofSeconds(1));
        assertThat(breaker.allowRequest()).isTrue();
    }

    @Test
    void a_late_success_from_before_the_breaker_opened_does_not_close_it() {
        fail(3);
        breaker.onSuccess();
        assertThat(breaker.state()).isEqualTo(State.OPEN);
    }
}
