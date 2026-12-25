package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * One aircraft position, exactly the shape of schemas/position.v1.json. It is both the Kafka
 * event and what the API returns for an aircraft. Units are in the field names. Unknown fields are
 * not refused when reading (Jackson 3 ignores them); ContractTest checks the field names.
 */
public record Position(
        @JsonProperty("schema_version") Integer schemaVersion,
        @JsonProperty("icao24") String icao24,
        @JsonProperty("callsign") String callsign,
        @JsonProperty("source") String source,
        @JsonProperty("position_source") String positionSource,
        @JsonProperty("lat") Double lat,
        @JsonProperty("lon") Double lon,
        @JsonProperty("alt_baro_ft") Integer altBaroFt,
        @JsonProperty("alt_geo_ft") Integer altGeoFt,
        @JsonProperty("gs_kt") Double gsKt,
        @JsonProperty("track_deg") Double trackDeg,
        @JsonProperty("vrate_fpm") Integer vrateFpm,
        @JsonProperty("on_ground") Boolean onGround,
        @JsonProperty("squawk") String squawk,
        @JsonProperty("t_position") String tPosition,
        @JsonProperty("t_received") String tReceived) {

    public static final int SCHEMA_VERSION = 1;

    public Position {
        Contract.require(
                schemaVersion != null && schemaVersion == SCHEMA_VERSION, "schema_version must be 1");
        Contract.pattern(icao24, Contract.ICAO24, "icao24");
        Contract.optionalPattern(callsign, Contract.CALLSIGN, "callsign");
        Contract.oneOf(source, Contract.SOURCES, "source");
        Contract.optionalOneOf(positionSource, Contract.POSITION_SOURCES, "position_source");
        Contract.required(lat, "lat");
        Contract.required(lon, "lon");
        Contract.range(lat, -90, 90, "lat");
        Contract.range(lon, -180, 180, "lon");
        Contract.range(altBaroFt, -1500, 60000, "alt_baro_ft");
        Contract.range(altGeoFt, -1500, 60000, "alt_geo_ft");
        Contract.require(gsKt == null || gsKt >= 0, "gs_kt must not be negative");
        Contract.require(
                trackDeg == null || (trackDeg >= 0 && trackDeg < 360),
                "track_deg must be at least 0 and below 360");
        Contract.required(onGround, "on_ground");
        Contract.optionalPattern(squawk, Contract.SQUAWK, "squawk");
        Contract.timestamp(tPosition, "t_position");
        Contract.timestamp(tReceived, "t_received");
    }
}
