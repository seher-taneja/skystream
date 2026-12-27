package dev.skystream.api.cache;

import java.time.Duration;
import java.util.function.IntUnaryOperator;

/**
 * Expiry with a random extra. Entries written at the same moment (a burst of requests) would
 * otherwise all expire at the same moment and all be reloaded at once.
 */
public final class Jitter {

    private Jitter() {}

    /**
     * @param base          the fixed part
     * @param jitterSeconds the extra is a whole number of seconds from 0 up to and including this
     * @param random        returns a number from 0 (inclusive) up to its argument (exclusive)
     */
    public static Duration ttl(Duration base, int jitterSeconds, IntUnaryOperator random) {
        int extra = jitterSeconds <= 0 ? 0 : random.applyAsInt(jitterSeconds + 1);
        return base.plusSeconds(extra);
    }
}
