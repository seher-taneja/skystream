package dev.skystream.api.service;

import dev.skystream.api.model.BoardEntry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Turns "the latest report of each aircraft near an airport" into arrivals and departures.
 *
 * <p>The design says only that the board shows arrivals and departures; this is the rule used
 * (recorded in ADR-009). An aircraft within {@value #RADIUS_NM} nm of the airport is
 * <ul>
 *   <li>on the ground, if it reports on_ground and is within {@value #GROUND_RADIUS_NM} nm;
 *   <li>arriving, if it descends at 300 ft/min or more and is at most 10,000 ft above the airport;
 *   <li>departing, if it climbs at 300 ft/min or more and is at most 10,000 ft above the airport;
 *   <li>otherwise not listed (cruising overhead, or no vertical rate).
 * </ul>
 */
public final class BoardBuilder {

    public static final double RADIUS_NM = 30.0;
    public static final double GROUND_RADIUS_NM = 3.0;
    public static final int MIN_VRATE_FPM = 300;
    public static final int MAX_AGL_FT = 10_000;

    /** What the database returns for one aircraft: its newest report. */
    public record Observation(
            String icao24,
            String callsign,
            double lat,
            double lon,
            Integer altBaroFt,
            Integer vrateFpm,
            boolean onGround,
            String tPosition) {}

    /** The airport a board is for. */
    public record AirportInfo(String ident, String name, double lat, double lon, int elevationFt) {}

    public record Result(
            List<BoardEntry> arrivals, List<BoardEntry> departures, List<BoardEntry> onGround) {}

    private BoardBuilder() {}

    public static Result build(AirportInfo airport, List<Observation> latest) {
        List<BoardEntry> arrivals = new ArrayList<>();
        List<BoardEntry> departures = new ArrayList<>();
        List<BoardEntry> ground = new ArrayList<>();
        for (Observation o : latest) {
            double distance = Geo.distanceNm(airport.lat(), airport.lon(), o.lat(), o.lon());
            if (distance > RADIUS_NM) {
                continue;
            }
            BoardEntry entry = new BoardEntry(o.icao24(), o.callsign(),
                    Math.round(distance * 10) / 10.0, o.altBaroFt(), o.vrateFpm(), o.onGround(),
                    o.tPosition());
            if (o.onGround()) {
                if (distance <= GROUND_RADIUS_NM) {
                    ground.add(entry);
                }
            } else if (isLow(o, airport) && o.vrateFpm() != null) {
                if (o.vrateFpm() <= -MIN_VRATE_FPM) {
                    arrivals.add(entry);
                } else if (o.vrateFpm() >= MIN_VRATE_FPM) {
                    departures.add(entry);
                }
            }
        }
        Comparator<BoardEntry> nearestFirst = Comparator.comparingDouble(BoardEntry::distanceNm);
        arrivals.sort(nearestFirst);
        departures.sort(nearestFirst);
        ground.sort(nearestFirst);
        return new Result(arrivals, departures, ground);
    }

    private static boolean isLow(Observation o, AirportInfo airport) {
        return o.altBaroFt() != null && o.altBaroFt() - airport.elevationFt() <= MAX_AGL_FT;
    }
}
