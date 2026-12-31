package dev.skystream.api.live;

import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Every live aircraft, in memory. Written by the Kafka listener threads, read by one task per
 * browser, safe for all of them at once.
 *
 * <p>Two structures: {@code latest} is the truth (one immutable entry per aircraft) and
 * {@code cells} is an index of 1-degree squares, so a map view looks at a few squares instead of
 * all ~10,000 aircraft. The index only narrows the search: the real position is always checked.
 */
final class LiveMap {

    /**
     * One aircraft's latest state. Immutable, so a reader never sees half an update.
     *
     * @param seq        number of this change; a browser that was sent the same number is up to date
     * @param fromStream true when it came from Kafka, false when it was filled in from Redis
     */
    record Entry(Position position, Instant tPosition, long seq, boolean fromStream) {}

    private final ConcurrentHashMap<String, Entry> latest = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Set<String>> cells = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Integer> cellOf = new ConcurrentHashMap<>();
    private final AtomicLong nextSeq = new AtomicLong();
    private final AtomicLong version = new AtomicLong();
    private final Clock clock;
    private final Duration ttl;

    LiveMap(Clock clock, Duration ttl) {
        this.clock = clock;
        this.ttl = ttl;
    }

    /** A new report from Kafka. Returns false when it was ignored (older, equal or already stale). */
    boolean update(Position position) {
        return merge(position, true);
    }

    /** A state read from Redis, to fill gaps (for example just after this API started). */
    void fill(Position position) {
        merge(position, false);
    }

    private boolean merge(Position position, boolean fromStream) {
        Instant time = Instant.parse(position.tPosition());
        if (time.isBefore(cutoff())) {
            return false;
        }
        Entry incoming = new Entry(position, time, nextSeq.incrementAndGet(), fromStream);
        // merge is one atomic step per aircraft: no other thread can write between the
        // comparison and the store, so an older position never replaces a newer one.
        Entry stored = latest.merge(position.icao24(), incoming, (current, next) ->
                next.tPosition().isAfter(current.tPosition()) ? withCallsign(next, current) : current);
        if (stored.seq() != incoming.seq()) {
            return false;
        }
        reindex(position.icao24());
        version.incrementAndGet(); // last, so whoever sees the new number also sees the change
        return true;
    }

    /** A report without a callsign keeps the one we know, as the Redis state cache does. */
    private static Entry withCallsign(Entry next, Entry current) {
        Position n = next.position();
        String known = current.position().callsign();
        if (n.callsign() != null || known == null) {
            return next;
        }
        Position merged = new Position(n.schemaVersion(), n.icao24(), known, n.source(),
                n.positionSource(), n.lat(), n.lon(), n.altBaroFt(), n.altGeoFt(), n.gsKt(),
                n.trackDeg(), n.vrateFpm(), n.onGround(), n.squawk(), n.tPosition(), n.tReceived());
        return new Entry(merged, next.tPosition(), next.seq(), next.fromStream());
    }

    /**
     * Puts the aircraft in the square it is in now. It reads the current entry inside an atomic
     * step per aircraft, so whichever thread runs last leaves the index matching the truth.
     */
    private void reindex(String icao24) {
        cellOf.compute(icao24, (id, oldCell) -> {
            Entry now = latest.get(id);
            Integer newCell = now == null ? null : cell(now.position().lat(), now.position().lon());
            if (!Objects.equals(oldCell, newCell)) {
                if (newCell != null) {
                    cells.computeIfAbsent(newCell, c -> ConcurrentHashMap.newKeySet()).add(id);
                }
                if (oldCell != null) {
                    cells.get(oldCell).remove(id);
                }
            }
            return newCell;
        });
    }

    /** Removes aircraft not heard from within the time limit. Returns how many. */
    int expire() {
        Instant cutoff = cutoff();
        int removed = 0;
        for (String id : latest.keySet()) {
            // Atomic again: an aircraft updated a moment ago is not removed.
            boolean[] stale = {false};
            latest.computeIfPresent(id, (k, e) -> {
                stale[0] = e.tPosition().isBefore(cutoff);
                return stale[0] ? null : e;
            });
            if (stale[0]) {
                reindex(id);
                removed++;
            }
        }
        if (removed > 0) {
            version.incrementAndGet();
        }
        return removed;
    }

    /** Aircraft inside the box now. */
    List<Entry> inBox(GeoBox box) {
        List<Entry> found = new ArrayList<>();
        for (int row = row(box.minLat()); row <= row(box.maxLat()); row++) {
            for (int col = col(box.minLon()); col <= col(box.maxLon()); col++) {
                for (String id : cells.getOrDefault(row * 360 + col, Set.of())) {
                    Entry e = latest.get(id);
                    if (isInside(e, box)) {
                        found.add(e);
                    }
                }
            }
        }
        return found;
    }

    /** Direct check of one aircraft, without the index. */
    boolean isInBox(String icao24, GeoBox box) {
        return isInside(latest.get(icao24), box);
    }

    private static boolean isInside(Entry e, GeoBox box) {
        return e != null && box.contains(e.position().lat(), e.position().lon());
    }

    /** Goes up after every change; the same number twice means nothing changed in between. */
    long version() {
        return version.get();
    }

    int size() {
        return latest.size();
    }

    private Instant cutoff() {
        return clock.instant().minus(ttl);
    }

    private static int cell(double lat, double lon) {
        return row(lat) * 360 + col(lon);
    }

    private static int row(double lat) {
        return Math.clamp((int) Math.floor(lat) + 90, 0, 179);
    }

    private static int col(double lon) {
        return Math.clamp((int) Math.floor(lon) + 180, 0, 359);
    }
}
