package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** One aircraft on an airport board. `distance_nm` is the distance to the airport. */
public record BoardEntry(
        @JsonProperty("icao24") String icao24,
        @JsonProperty("callsign") String callsign,
        @JsonProperty("distance_nm") double distanceNm,
        @JsonProperty("alt_baro_ft") Integer altBaroFt,
        @JsonProperty("vrate_fpm") Integer vrateFpm,
        @JsonProperty("on_ground") boolean onGround,
        @JsonProperty("t_position") String tPosition) {}
