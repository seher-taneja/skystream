package dev.skystream.api.live;

import dev.skystream.api.model.Alert;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Lets an alert through only when it says something new. After a restart the detectors publish the
 * last 15 minutes again (ADR-004); without this check every browser would be told twice, and the
 * burst could overflow the alert queues.
 */
final class AlertFilter {

    private static final int REMEMBERED = 10_000;
    private static final List<String> ORDER = List.of("open", "updated", "closed");

    private record Seen(Instant updated, int status) {}

    private final Map<String, Seen> seen = new LinkedHashMap<>(256, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Seen> eldest) {
            return size() > REMEMBERED;
        }
    };

    synchronized boolean isNew(Alert alert) {
        Seen next = new Seen(Instant.parse(alert.tUpdated()), ORDER.indexOf(alert.status()));
        Seen last = seen.get(alert.alertId());
        boolean isNew = last == null
                || next.updated().isAfter(last.updated())
                || (next.updated().equals(last.updated()) && next.status() > last.status());
        if (isNew) {
            seen.put(alert.alertId(), next);
        }
        return isNew;
    }
}
