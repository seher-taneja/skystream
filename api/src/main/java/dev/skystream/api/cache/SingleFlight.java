package dev.skystream.api.cache;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Single flight: when many requests need the same missing value at the same moment, one of them
 * (the leader) loads it and the others wait for that one result. Without it, a popular key that
 * expires would send hundreds of identical queries to the database at once (a cache stampede).
 *
 * <p>It works inside one API instance only. Two instances can still load the same key once each,
 * which is acceptable: the database sees 2 queries instead of 200.
 */
public final class SingleFlight {

    // key -> the load that is running right now
    private final ConcurrentHashMap<String, CompletableFuture<Object>> running =
            new ConcurrentHashMap<>();

    @SuppressWarnings("unchecked")
    public <T> T run(String key, Supplier<T> loader) {
        CompletableFuture<Object> mine = new CompletableFuture<>();
        // putIfAbsent is atomic: exactly one caller gets null back and becomes the leader.
        CompletableFuture<Object> leader = running.putIfAbsent(key, mine);
        if (leader != null) {
            return (T) waitFor(leader); // a load for this key is already running: wait for it
        }
        try {
            T value = loader.get();
            mine.complete(value); // wakes every waiter with the same value
            return value;
        } catch (RuntimeException e) {
            mine.completeExceptionally(e); // waiters see the same failure
            throw e;
        } finally {
            running.remove(key, mine); // the next miss starts a new load
        }
    }

    private static Object waitFor(CompletableFuture<Object> leader) {
        try {
            return leader.join(); // parks a virtual thread cheaply
        } catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException cause) {
                throw cause;
            }
            throw e;
        }
    }
}
