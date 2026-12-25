package dev.skystream.api.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/** One alert state change, exactly the shape of schemas/alert.v1.json. */
@JsonIgnoreProperties(ignoreUnknown = false)
public record Alert(
        @JsonProperty("schema_version") Integer schemaVersion,
        @JsonProperty("alert_id") String alertId,
        @JsonProperty("kind") String kind,
        @JsonProperty("severity") String severity,
        @JsonProperty("status") String status,
        @JsonProperty("icao24") String icao24,
        @JsonProperty("callsign") String callsign,
        @JsonProperty("t_start") String tStart,
        @JsonProperty("t_updated") String tUpdated,
        @JsonProperty("t_closed") String tClosed,
        @JsonProperty("lat") Double lat,
        @JsonProperty("lon") Double lon,
        @JsonProperty("reason") String reason) {

    public static final int SCHEMA_VERSION = 1;

    public Alert {
        Contract.require(schemaVersion != null && schemaVersion == SCHEMA_VERSION, "schema_version must be 1");
        Contract.pattern(alertId, Contract.ALERT_ID, "alert_id");
        Contract.oneOf(kind, Contract.KINDS, "kind");
        Contract.oneOf(severity, Contract.SEVERITIES, "severity");
        Contract.oneOf(status, Contract.STATUSES, "status");
        Contract.pattern(icao24, Contract.ICAO24, "icao24");
        Contract.optionalPattern(callsign, Contract.CALLSIGN, "callsign");
        Contract.timestamp(tStart, "t_start");
        Contract.timestamp(tUpdated, "t_updated");
        Contract.optionalTimestamp(tClosed, "t_closed");
        Contract.range(lat, -90, 90, "lat");
        Contract.range(lon, -180, 180, "lon");
        Contract.require(
                reason != null && !reason.isEmpty() && reason.length() <= 300,
                "reason must be 1 to 300 characters");
    }
}
