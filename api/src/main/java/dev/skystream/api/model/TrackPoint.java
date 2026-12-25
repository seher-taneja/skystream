package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/** One point of a recent flight track, read from the positions table. */
public record TrackPoint(
        @JsonProperty("t_position") String tPosition,
        @JsonProperty("lat") double lat,
        @JsonProperty("lon") double lon,
        @JsonProperty("alt_baro_ft") Integer altBaroFt,
        @JsonProperty("gs_kt") Double gsKt,
        @JsonProperty("track_deg") Double trackDeg,
        @JsonProperty("vrate_fpm") Integer vrateFpm,
        @JsonProperty("on_ground") Boolean onGround) {}
