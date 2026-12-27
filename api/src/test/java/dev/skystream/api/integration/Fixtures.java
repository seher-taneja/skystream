package dev.skystream.api.integration;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Test data written the way the real pipeline writes it. */
final class Fixtures {

    private Fixtures() {}

    /** An aircraft in Redis, in the layout the Python state-cache uses (ADR-008). */
    static void aircraft(StringRedisTemplate redis, String icao24, String callsign, double lat,
            double lon, int altFt) {
        Map<String, String> hash = new LinkedHashMap<>();
        hash.put("icao24", icao24);
        if (callsign != null) {
            hash.put("callsign", callsign);
        }
        hash.put("source", "opensky");
        hash.put("position_source", "adsb");
        hash.put("lat", Double.toString(lat));
        hash.put("lon", Double.toString(lon));
        hash.put("alt_baro_ft", Integer.toString(altFt));
        hash.put("gs_kt", "168.4");
        hash.put("track_deg", "176.0");
        hash.put("vrate_fpm", "-750");
        hash.put("on_ground", "0");
        hash.put("squawk", "4271");
        hash.put("t_position", "2026-12-25T12:00:00Z");
        hash.put("t_received", "2026-12-25T12:00:01Z");
        String key = "aircraft:" + icao24;
        redis.opsForHash().putAll(key, hash);
        redis.expire(key, Duration.ofMinutes(6));
        redis.opsForGeo().add("aircraft:geo", new Point(lon, lat), icao24);
        redis.opsForZSet().add("aircraft:seen", icao24, System.currentTimeMillis());
    }

    /** One report in the positions table, `minutesAgo` minutes before now. */
    static void position(JdbcClient jdbc, String icao24, String callsign, double lat, double lon,
            Integer altFt, Integer vrateFpm, boolean onGround, int minutesAgo) {
        OffsetDateTime when = OffsetDateTime.ofInstant(
                Instant.now().minus(Duration.ofMinutes(minutesAgo)), ZoneOffset.UTC);
        jdbc.sql("""
                        INSERT INTO positions (t_position, icao24, callsign, lat, lon, alt_baro_ft,
                                               gs_kt, track_deg, vrate_fpm, on_ground, squawk, source,
                                               t_received)
                        VALUES (:t, :icao24, :callsign, :lat, :lon, :alt, 168.4, 176.0, :vrate, :ground,
                                '4271', 1, :t)
                        ON CONFLICT (icao24, t_position) DO NOTHING
                        """)
                .param("t", when)
                .param("icao24", icao24)
                .param("callsign", callsign)
                .param("lat", lat)
                .param("lon", lon)
                .param("alt", altFt)
                .param("vrate", vrateFpm)
                .param("ground", onGround)
                .update();
    }

    static void alert(JdbcClient jdbc, String id, String kind, String status, String icao24) {
        jdbc.sql("""
                        INSERT INTO alerts (alert_id, kind, severity, status, icao24, callsign, t_start,
                                            t_updated, t_closed, lat, lon, reason)
                        VALUES (:id, :kind, 'medium', :status, :icao24, 'TST123', now() - interval '5 minutes',
                                now(), CASE WHEN :status = 'closed' THEN now() END, 30.2, -97.7,
                                'Test alert.')
                        """)
                .param("id", id)
                .param("kind", kind)
                .param("status", status)
                .param("icao24", icao24)
                .update();
    }

    static void airport(JdbcClient jdbc, String ident, String name, double lat, double lon,
            int elevationFt) {
        jdbc.sql("""
                        INSERT INTO airports (ident, name, type, lat, lon, elevation_ft)
                        VALUES (:ident, :name, 'medium_airport', :lat, :lon, :elev)
                        ON CONFLICT (ident) DO NOTHING
                        """)
                .param("ident", ident)
                .param("name", name)
                .param("lat", lat)
                .param("lon", lon)
                .param("elev", elevationFt)
                .update();
    }
}
