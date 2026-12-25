package dev.skystream.api.store;

import dev.skystream.api.model.Alert;
import dev.skystream.api.model.TrackPoint;
import dev.skystream.api.service.BoardBuilder.AirportInfo;
import dev.skystream.api.service.BoardBuilder.Observation;
import dev.skystream.api.service.InputRules.AlertFilter;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Reads TimescaleDB with plain SQL through JdbcClient (no ORM; see ADR-009). */
@Repository
public class JdbcHistoryStore implements HistoryStore {

    private final JdbcClient jdbc;

    public JdbcHistoryStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public List<TrackPoint> track(String icao24, Instant from, int limit) {
        return jdbc.sql("""
                        SELECT t_position, lat, lon, alt_baro_ft, gs_kt, track_deg, vrate_fpm, on_ground
                        FROM positions
                        WHERE icao24 = :icao24 AND t_position >= :from
                        ORDER BY t_position
                        LIMIT :limit
                        """)
                .param("icao24", icao24)
                .param("from", utc(from))
                .param("limit", limit + 1)
                .query((rs, row) -> new TrackPoint(
                        instant(rs, "t_position"),
                        rs.getDouble("lat"),
                        rs.getDouble("lon"),
                        integer(rs, "alt_baro_ft"),
                        real(rs, "gs_kt"),
                        real(rs, "track_deg"),
                        integer(rs, "vrate_fpm"),
                        bool(rs, "on_ground")))
                .list();
    }

    @Override
    public Optional<AirportInfo> airport(String ident) {
        return jdbc.sql("SELECT ident, name, lat, lon, elevation_ft FROM airports WHERE ident = :ident")
                .param("ident", ident)
                .query((rs, row) -> new AirportInfo(
                        rs.getString("ident"),
                        rs.getString("name"),
                        rs.getDouble("lat"),
                        rs.getDouble("lon"),
                        Optional.ofNullable(integer(rs, "elevation_ft")).orElse(0)))
                .optional();
    }

    @Override
    public List<Observation> latestNear(
            double minLat, double maxLat, double minLon, double maxLon, Instant since) {
        return jdbc.sql("""
                        SELECT DISTINCT ON (icao24)
                               icao24, callsign, lat, lon, alt_baro_ft, vrate_fpm, on_ground, t_position
                        FROM positions
                        WHERE t_position >= :since
                          AND lat BETWEEN :minLat AND :maxLat
                          AND lon BETWEEN :minLon AND :maxLon
                        ORDER BY icao24, t_position DESC
                        """)
                .param("since", utc(since))
                .param("minLat", minLat)
                .param("maxLat", maxLat)
                .param("minLon", minLon)
                .param("maxLon", maxLon)
                .query((rs, row) -> new Observation(
                        rs.getString("icao24"),
                        rs.getString("callsign"),
                        rs.getDouble("lat"),
                        rs.getDouble("lon"),
                        integer(rs, "alt_baro_ft"),
                        integer(rs, "vrate_fpm"),
                        Boolean.TRUE.equals(bool(rs, "on_ground")),
                        instant(rs, "t_position")))
                .list();
    }

    @Override
    public List<Alert> alerts(AlertFilter filter, int limit) {
        String where = switch (filter) {
            case OPEN -> "WHERE status <> 'closed'";
            case CLOSED -> "WHERE status = 'closed'";
            case ALL -> "";
        };
        return jdbc.sql("""
                        SELECT alert_id, kind, severity, status, icao24, callsign,
                               t_start, t_updated, t_closed, lat, lon, reason
                        FROM alerts
                        """ + where + """
                         ORDER BY t_updated DESC
                         LIMIT :limit
                        """)
                .param("limit", limit)
                .query((rs, row) -> new Alert(
                        Alert.SCHEMA_VERSION,
                        rs.getString("alert_id"),
                        rs.getString("kind"),
                        rs.getString("severity"),
                        rs.getString("status"),
                        rs.getString("icao24"),
                        rs.getString("callsign"),
                        instant(rs, "t_start"),
                        instant(rs, "t_updated"),
                        instant(rs, "t_closed"),
                        decimal(rs, "lat"),
                        decimal(rs, "lon"),
                        rs.getString("reason")))
                .list();
    }

    private static OffsetDateTime utc(Instant instant) {
        return OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    /** timestamptz column as RFC 3339 UTC text ending in Z; null stays null. */
    private static String instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant().toString();
    }

    private static Integer integer(ResultSet rs, String column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }

    private static Double decimal(ResultSet rs, String column) throws SQLException {
        double value = rs.getDouble(column);
        return rs.wasNull() ? null : value;
    }

    /** A `real` (float4) column: 168.4 must come back as 168.4, not 168.39999389648438. */
    private static Double real(ResultSet rs, String column) throws SQLException {
        float value = rs.getFloat(column);
        return rs.wasNull() ? null : Double.valueOf(Float.toString(value));
    }

    private static Boolean bool(ResultSet rs, String column) throws SQLException {
        boolean value = rs.getBoolean(column);
        return rs.wasNull() ? null : value;
    }
}
