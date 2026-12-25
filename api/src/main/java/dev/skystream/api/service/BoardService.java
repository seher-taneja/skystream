package dev.skystream.api.service;

import dev.skystream.api.model.Board;
import dev.skystream.api.service.BoardBuilder.AirportInfo;
import dev.skystream.api.store.HistoryStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.springframework.stereotype.Service;

/** Arrivals and departures near an airport (cached in Milestone 6b). */
@Service
public class BoardService {

    /** Only reports this recent count: an aircraft not heard from in 10 minutes is not "near". */
    static final Duration RECENT = Duration.ofMinutes(10);

    private final HistoryStore history;
    private final InputRules rules;
    private final Clock clock;

    public BoardService(HistoryStore history, InputRules rules, Clock clock) {
        this.history = history;
        this.rules = rules;
        this.clock = clock;
    }

    public Board board(String rawAirport) {
        String ident = rules.airport(rawAirport);
        AirportInfo airport = history.airport(ident)
                .orElseThrow(() -> new NotFoundException("airport " + ident + " is not known"));
        Instant now = clock.instant();
        // A box around the airport a little larger than the board's radius; exact distance is
        // then checked in BoardBuilder.
        double latDelta = BoardBuilder.RADIUS_NM / 60.0 * 1.05;
        double lonDelta = latDelta / Math.max(0.1, Math.cos(Math.toRadians(airport.lat())));
        var latest = history.latestNear(airport.lat() - latDelta, airport.lat() + latDelta,
                airport.lon() - lonDelta, airport.lon() + lonDelta, now.minus(RECENT));
        BoardBuilder.Result result = BoardBuilder.build(airport, latest);
        return new Board(airport.ident(), airport.name(), now.toString(), result.arrivals(),
                result.departures(), result.onGround());
    }
}
