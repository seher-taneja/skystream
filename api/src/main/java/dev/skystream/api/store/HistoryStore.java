package dev.skystream.api.store;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.TrackPoint;
import dev.skystream.api.service.BoardBuilder;
import dev.skystream.api.service.InputRules.AlertFilter;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Everything read from TimescaleDB. */
public interface HistoryStore {

    /** Points of one aircraft since `from`, oldest first, at most `limit + 1`. */
    List<TrackPoint> track(String icao24, Instant from, int limit);

    Optional<BoardBuilder.AirportInfo> airport(String ident);

    /** Newest report of each aircraft since `since` inside the given box. */
    List<BoardBuilder.Observation> latestNear(
            double minLat, double maxLat, double minLon, double maxLon, Instant since);

    /** Alerts, most recently updated first, at most `limit`. */
    List<Alert> alerts(AlertFilter filter, int limit);
}
