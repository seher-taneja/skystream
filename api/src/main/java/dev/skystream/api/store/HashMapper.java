package dev.skystream.api.store;

import dev.skystream.api.model.Position;
import java.util.Map;
import java.util.Optional;

/**
 * Reads one aircraft hash from Redis (written by the Python state-cache, see
 * ingest/.../state_cache.py hash_fields) into a Position. Missing fields stay null.
 */
public final class HashMapper {

    private HashMapper() {}

    /** Empty when the hash is missing, or unreadable (it is skipped rather than failing the request). */
    public static Optional<Position> toPosition(Map<String, String> hash) {
        if (hash == null || hash.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new Position(
                    Position.SCHEMA_VERSION,
                    hash.get("icao24"),
                    hash.get("callsign"),
                    hash.get("source"),
                    hash.get("position_source"),
                    number(hash, "lat"),
                    number(hash, "lon"),
                    whole(hash, "alt_baro_ft"),
                    whole(hash, "alt_geo_ft"),
                    number(hash, "gs_kt"),
                    number(hash, "track_deg"),
                    whole(hash, "vrate_fpm"),
                    "1".equals(hash.get("on_ground")),
                    hash.get("squawk"),
                    hash.get("t_position"),
                    hash.get("t_received")));
        } catch (IllegalArgumentException e) { // includes NumberFormatException
            return Optional.empty();
        }
    }

    private static Double number(Map<String, String> hash, String field) {
        String value = hash.get(field);
        return value == null ? null : Double.valueOf(value);
    }

    /** The Python side writes whole numbers as text such as "3200" (never "3200.0"). */
    private static Integer whole(Map<String, String> hash, String field) {
        String value = hash.get(field);
        return value == null ? null : Integer.valueOf(value);
    }
}
