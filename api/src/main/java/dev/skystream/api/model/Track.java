package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** The recent track of one aircraft, oldest point first. */
public record Track(
        @JsonProperty("icao24") String icao24,
        @JsonProperty("minutes") int minutes,
        @JsonProperty("truncated") boolean truncated,
        @JsonProperty("points") List<TrackPoint> points) {}
