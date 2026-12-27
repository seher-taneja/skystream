package dev.skystream.api.cache;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/**
 * Stops the API from trying a broken Redis on every request.
 *
 * <pre>
 * CLOSED     normal: every request may use Redis. {@code failureThreshold} failures within
 *            {@code window} open the breaker.
 * OPEN       Redis is skipped (requests go straight to the database) for {@code openFor}.
 * HALF_OPEN  after that time exactly one request may try Redis. Success closes the breaker,
 *            failure opens it again.
 * </pre>
 */
public final class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final int failureThreshold;
    private final Duration window;
    private final Duration openFor;
    private final Clock clock;

    private State state = State.CLOSED;
    private int failures;
    private Instant windowStart;
    private Instant openUntil;
    private boolean probeInFlight;

    public CircuitBreaker(int failureThreshold, Duration window, Duration openFor, Clock clock) {
        this.failureThreshold = failureThreshold;
        this.window = window;
        this.openFor = openFor;
        this.clock = clock;
    }

    /** True when the caller may use Redis. Every true must be followed by onSuccess or onFailure. */
    public synchronized boolean allowRequest() {
        switch (state) {
            case CLOSED:
                return true;
            case OPEN:
                if (clock.instant().isBefore(openUntil)) {
                    return false;
                }
                state = State.HALF_OPEN;
                probeInFlight = true;
                return true; // the one probe
            default: // HALF_OPEN
                if (probeInFlight) {
                    return false;
                }
                probeInFlight = true;
                return true;
        }
    }

    public synchronized void onSuccess() {
        if (state == State.OPEN) {
            return; // a late answer to a request that started before the breaker opened
        }
        state = State.CLOSED;
        failures = 0;
        probeInFlight = false;
    }

    public synchronized void onFailure() {
        Instant now = clock.instant();
        switch (state) {
            case OPEN:
                return;
            case HALF_OPEN:
                open(now);
                return;
            default: // CLOSED
                if (failures == 0 || now.isAfter(windowStart.plus(window))) {
                    windowStart = now;
                    failures = 0;
                }
                failures++;
                if (failures >= failureThreshold) {
                    open(now);
                }
        }
    }

    public synchronized State state() {
        return state;
    }

    private void open(Instant now) {
        state = State.OPEN;
        openUntil = now.plus(openFor);
        failures = 0;
        probeInFlight = false;
    }
}
