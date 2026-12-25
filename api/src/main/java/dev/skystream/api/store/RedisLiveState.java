package dev.skystream.api.store;

import dev.skystream.api.model.Position;
import dev.skystream.api.service.Geo;
import dev.skystream.api.service.GeoBox;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

/**
 * Live aircraft from Redis. Keys (ADR-008): aircraft:{icao24} hash, aircraft:geo GEO set,
 * aircraft:seen sorted set of last-seen times.
 */
@Repository
public class RedisLiveState implements LiveState {

    static final String GEO_KEY = "aircraft:geo";
    static final String SEEN_KEY = "aircraft:seen";
    static final String HASH_PREFIX = "aircraft:";

    // GEOSEARCH answers from memory; the script only exists to send the command with its options.
    private static final DefaultRedisScript<List> GEOSEARCH = new DefaultRedisScript<>(
            "return redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[1], ARGV[2], "
                    + "'BYBOX', ARGV[3], ARGV[4], 'km', 'ASC', 'COUNT', ARGV[5])",
            List.class);

    private final StringRedisTemplate redis;

    public RedisLiveState(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public List<Position> inBox(GeoBox box, int limit) {
        // The GEO search box is measured in kilometres at the centre, so its corners differ a
        // little from the exact lat/lon rectangle; ask for a little more and filter exactly.
        int ask = limit + limit / 10 + 10;
        List<?> raw = redis.execute(GEOSEARCH, List.of(GEO_KEY),
                Double.toString(box.centerLon()), Double.toString(box.centerLat()),
                Double.toString(Math.max(box.widthKm(), 0.001) * 1.02),
                Double.toString(Math.max(box.heightKm(), 0.001) * 1.02), Integer.toString(ask));
        List<String> ids = strings(raw);
        List<Position> inside = new ArrayList<>();
        for (Position p : load(ids)) {
            if (box.contains(p.lat(), p.lon())) {
                inside.add(p);
            }
        }
        inside.sort((a, b) -> Double.compare(
                Geo.distanceNm(box.centerLat(), box.centerLon(), a.lat(), a.lon()),
                Geo.distanceNm(box.centerLat(), box.centerLon(), b.lat(), b.lon())));
        return inside.size() > limit + 1 ? new ArrayList<>(inside.subList(0, limit + 1)) : inside;
    }

    @Override
    public Optional<Position> byIcao24(String icao24) {
        Map<Object, Object> entries = redis.opsForHash().entries(HASH_PREFIX + icao24);
        Map<String, String> hash = new java.util.HashMap<>();
        entries.forEach((k, v) -> hash.put(String.valueOf(k), String.valueOf(v)));
        return HashMapper.toPosition(hash);
    }

    @Override
    public List<Position> byCallsign(String callsign, int limit) {
        // No callsign index exists (the design lists none): look at every live aircraft's
        // callsign in one pipelined round trip. Fine for ~10,000 aircraft; measured in Milestone 9.
        var seen = redis.opsForZSet().range(SEEN_KEY, 0, -1);
        List<String> ids = seen == null ? List.of() : new ArrayList<>(seen);
        List<Object> callsigns = redis.executePipelined((org.springframework.data.redis.core.RedisCallback<Object>)
                (RedisConnection con) -> {
                    byte[] field = "callsign".getBytes(StandardCharsets.UTF_8);
                    for (String id : ids) {
                        con.hashCommands().hGet((HASH_PREFIX + id).getBytes(StandardCharsets.UTF_8), field);
                    }
                    return null;
                });
        List<String> matches = new ArrayList<>();
        for (int i = 0; i < ids.size() && i < callsigns.size(); i++) {
            if (callsign.equals(callsigns.get(i))) {
                matches.add(ids.get(i));
            }
        }
        List<Position> found = load(matches);
        return found.size() > limit ? new ArrayList<>(found.subList(0, limit)) : found;
    }

    /** One pipelined HGETALL per id; aircraft that expired in between are skipped. */
    private List<Position> load(List<String> ids) {
        if (ids.isEmpty()) {
            return List.of();
        }
        List<Object> results = redis.executePipelined((org.springframework.data.redis.core.RedisCallback<Object>)
                (RedisConnection con) -> {
                    for (String id : ids) {
                        con.hashCommands().hGetAll((HASH_PREFIX + id).getBytes(StandardCharsets.UTF_8));
                    }
                    return null;
                });
        List<Position> positions = new ArrayList<>();
        for (Object result : results) {
            if (result instanceof Map<?, ?> map) {
                Map<String, String> hash = new java.util.HashMap<>();
                map.forEach((k, v) -> hash.put(String.valueOf(k), String.valueOf(v)));
                HashMapper.toPosition(hash).ifPresent(positions::add);
            }
        }
        return positions;
    }

    private static List<String> strings(List<?> raw) {
        List<String> out = new ArrayList<>();
        if (raw != null) {
            for (Object o : raw) {
                out.add(String.valueOf(o));
            }
        }
        return out;
    }
}
