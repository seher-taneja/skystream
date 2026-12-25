package dev.skystream.api.store;

import dev.skystream.api.model.Position;
import dev.skystream.api.service.GeoBox;
import java.util.List;
import java.util.Optional;

/** The latest state of every live aircraft (kept in Redis by the state-cache service). */
public interface LiveState {

    /** Aircraft inside the box, nearest the centre first; at most `limit + 1` (so the caller can tell it was cut). */
    List<Position> inBox(GeoBox box, int limit);

    Optional<Position> byIcao24(String icao24);

    /** Aircraft whose callsign equals `callsign` exactly (upper case). */
    List<Position> byCallsign(String callsign, int limit);
}
