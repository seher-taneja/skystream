package dev.skystream.api.service;

import dev.skystream.api.model.Track;
import dev.skystream.api.model.TrackPoint;
import dev.skystream.api.store.HistoryStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.springframework.stereotype.Service;

/** Recent flight track of one aircraft, read from TimescaleDB (cached in Milestone 6b). */
@Service
public class TrackService {

    private final HistoryStore history;
    private final InputRules rules;
    private final Clock clock;

    public TrackService(HistoryStore history, InputRules rules, Clock clock) {
        this.history = history;
        this.rules = rules;
        this.clock = clock;
    }

    public Track track(String rawIcao24, String rawMinutes) {
        String icao24 = rules.icao24(rawIcao24);
        int minutes = rules.minutes(rawMinutes);
        int limit = rules.limits().maxTrackPoints();
        Instant from = clock.instant().minus(Duration.ofMinutes(minutes));
        List<TrackPoint> points = history.track(icao24, from, limit);
        boolean truncated = points.size() > limit;
        return new Track(icao24, minutes, truncated,
                List.copyOf(truncated ? points.subList(0, limit) : points));
    }
}
