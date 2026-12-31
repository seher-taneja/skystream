package dev.skystream.api.live;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One connected browser: what it is looking at, what it already has, and what is waiting for it.
 *
 * <p>Threads: any thread may leave something for the browser (a view, an alert, a ping). Only
 * {@link #flush} sends, and {@code busy} allows one flush at a time. The fields marked "flush
 * only" therefore need no lock.
 *
 * <p>Slow browsers: while a flush is stuck sending, no other starts and nothing is queued for
 * positions. The next flush compares the live map with what the browser has, so it sends only the
 * latest state of each aircraft, however many reports came in between (conflation).
 */
final class LiveClient {

    private final ClientSender sender;
    private final LiveMap map;
    private final SnapshotSource snapshots;
    private final LiveMetrics metrics;
    private final Clock clock;

    private final BlockingQueue<Alert> alerts;
    private final AtomicReference<GeoBox> newView = new AtomicReference<>();
    private final AtomicReference<String> error = new AtomicReference<>();
    private final AtomicBoolean pingDue = new AtomicBoolean();
    private final AtomicBoolean busy = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile long sentVersion = -1;
    private volatile Duration lastRoundTrip;

    private GeoBox view;                                       // flush only
    private Map<String, Long> sent = new HashMap<>();          // flush only: icao24 -> change number

    LiveClient(ClientSender sender, LiveMap map, SnapshotSource snapshots, LiveMetrics metrics,
            Clock clock, int alertQueueSize) {
        this.sender = sender;
        this.map = map;
        this.snapshots = snapshots;
        this.metrics = metrics;
        this.clock = clock;
        this.alerts = new ArrayBlockingQueue<>(alertQueueSize);
    }

    // ---- called from any thread -------------------------------------------------------------

    /** The browser moved its map. If it moves again before the next flush, only the last counts. */
    void look(GeoBox box) {
        newView.set(box);
    }

    /** False when the queue is full: this browser can no longer be kept complete. */
    boolean offer(Alert alert) {
        return alerts.offer(alert);
    }

    void pingSoon() {
        pingDue.set(true);
    }

    void roundTrip(Duration trip) {
        lastRoundTrip = trip;
    }

    void errorSoon(String message) {
        error.set(message);
    }

    /** True for the one caller that may now run {@link #flush}. */
    boolean tryStart() {
        return !closed.get() && busy.compareAndSet(false, true);
    }

    boolean hasWork() {
        return newView.get() != null || !alerts.isEmpty() || pingDue.get() || error.get() != null
                || sentVersion != map.version();
    }

    long sendingForMs() {
        return sender.sendingForMs();
    }

    boolean isClosed() {
        return closed.get();
    }

    /** Stops all further sending. True the first time only. */
    boolean markClosed() {
        return closed.compareAndSet(false, true);
    }

    void closeConnection(ClientSender.CloseReason reason) {
        sender.close(reason);
    }

    // ---- one at a time, after tryStart() ----------------------------------------------------

    /** Sends everything that is waiting: alerts first, then positions. */
    void flush() throws IOException {
        try {
            Alert alert;
            while ((alert = alerts.poll()) != null) {
                send("alert", Protocol.alert(alert));
            }
            String problem = error.getAndSet(null);
            if (problem != null) {
                send("error", Protocol.error(problem));
            }
            GeoBox next = newView.getAndSet(null);
            if (next != null) {
                view = next;
                sendSnapshot();
            } else {
                sendDelta();
            }
            if (pingDue.getAndSet(false)) {
                send("ping", Protocol.ping(clock.instant(), lastRoundTrip));
            }
        } finally {
            busy.set(false);
        }
    }

    private void sendSnapshot() throws IOException {
        snapshots.fill(map, view);
        long version = map.version(); // before reading, so a change during the read is sent next time
        Map<String, Long> nowSent = new HashMap<>();
        List<Position> aircraft = new ArrayList<>();
        for (LiveMap.Entry e : map.inBox(view)) {
            nowSent.put(e.position().icao24(), e.seq());
            aircraft.add(e.position());
        }
        send("snapshot", Protocol.snapshot(aircraft, clock.instant()));
        sent = nowSent;
        sentVersion = version;
    }

    private void sendDelta() throws IOException {
        long version = map.version();
        if (view == null || version == sentVersion) {
            sentVersion = version;
            return;
        }
        List<LiveMap.Entry> changed = new ArrayList<>();
        Map<String, Long> nowSent = new HashMap<>();
        for (LiveMap.Entry e : map.inBox(view)) {
            String id = e.position().icao24();
            nowSent.put(id, e.seq());
            Long had = sent.get(id);
            if (had == null || had != e.seq()) {
                changed.add(e);
            }
        }
        List<String> removes = new ArrayList<>();
        for (Map.Entry<String, Long> had : sent.entrySet()) {
            String id = had.getKey();
            if (!nowSent.containsKey(id)) {
                if (map.isInBox(id, view)) {
                    nowSent.put(id, had.getValue()); // changed square while we looked: next tick
                } else {
                    removes.add(id);
                }
            }
        }
        if (!changed.isEmpty() || !removes.isEmpty()) {
            Instant now = clock.instant();
            send("delta", Protocol.delta(
                    changed.stream().map(LiveMap.Entry::position).toList(), removes,
                    changed.stream().filter(e -> !e.fromStream())
                            .map(e -> e.position().icao24()).toList(), now));
            for (LiveMap.Entry e : changed) {
                if (e.fromStream()) { // not for old states filled in from Redis
                    Duration delay = Duration.between(Instant.parse(e.position().tReceived()), now);
                    metrics.serverDelay(delay.isNegative() ? Duration.ZERO : delay);
                }
            }
        }
        sent = nowSent;
        sentVersion = version;
    }

    private void send(String type, String json) throws IOException {
        sender.send(json);
        metrics.sent(type);
    }
}
