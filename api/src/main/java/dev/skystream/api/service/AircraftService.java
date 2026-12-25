package dev.skystream.api.service;

import dev.skystream.api.model.AircraftBox;
import dev.skystream.api.model.Position;
import dev.skystream.api.store.LiveState;
import java.util.List;
import org.springframework.stereotype.Service;

/** Live aircraft: by box, by address and by callsign. All answered from Redis. */
@Service
public class AircraftService {

    private final LiveState live;
    private final InputRules rules;

    public AircraftService(LiveState live, InputRules rules) {
        this.live = live;
        this.rules = rules;
    }

    public AircraftBox inBox(String rawBbox) {
        GeoBox box = rules.box(rawBbox);
        int limit = rules.limits().maxAircraftPerBox();
        List<Position> found = live.inBox(box, limit);
        boolean truncated = found.size() > limit;
        List<Position> shown = truncated ? found.subList(0, limit) : found;
        return new AircraftBox(shown.size(), truncated, List.copyOf(shown));
    }

    public Position one(String rawIcao24) {
        String icao24 = rules.icao24(rawIcao24);
        return live.byIcao24(icao24)
                .orElseThrow(() -> new NotFoundException(
                        "aircraft " + icao24 + " is not live (not seen in the last 6 minutes)"));
    }

    public List<Position> search(String rawCallsign) {
        String callsign = rules.callsign(rawCallsign);
        return live.byCallsign(callsign, rules.limits().maxSearchResults());
    }
}
