package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** Aircraft inside a map box. `truncated` is true when the box held more than the limit. */
public record AircraftBox(
        @JsonProperty("count") int count,
        @JsonProperty("truncated") boolean truncated,
        @JsonProperty("aircraft") List<Position> aircraft) {}
