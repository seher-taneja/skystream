package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * Arrivals and departures near an airport, worked out from the last few minutes of positions
 * (see BoardBuilder for the exact rule).
 */
public record Board(
        @JsonProperty("airport") String airport,
        @JsonProperty("name") String name,
        @JsonProperty("generated_at") String generatedAt,
        @JsonProperty("arrivals") List<BoardEntry> arrivals,
        @JsonProperty("departures") List<BoardEntry> departures,
        @JsonProperty("on_ground") List<BoardEntry> onGround) {}
