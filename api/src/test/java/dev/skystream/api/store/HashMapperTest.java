package dev.skystream.api.store;

import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.model.Position;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HashMapperTest {

    /** A hash exactly as the Python state-cache writes it (state_cache.hash_fields). */
    private static Map<String, String> full() {
        Map<String, String> h = new HashMap<>();
        h.put("icao24", "a1b2c3");
        h.put("callsign", "UAL123");
        h.put("source", "opensky");
        h.put("position_source", "adsb");
        h.put("lat", "30.1945");
        h.put("lon", "-97.6699");
        h.put("alt_baro_ft", "3200");
        h.put("alt_geo_ft", "3375");
        h.put("gs_kt", "168.4");
        h.put("track_deg", "176.0");
        h.put("vrate_fpm", "-750");
        h.put("on_ground", "0");
        h.put("squawk", "4271");
        h.put("t_position", "2026-12-14T18:03:05Z");
        h.put("t_received", "2026-12-14T18:03:07.412Z");
        h.put("t_position_ms", "1765735385000");
        return h;
    }

    @Test
    void reads_every_field_of_a_full_hash() {
        Position p = HashMapper.toPosition(full()).orElseThrow();
        assertThat(p.icao24()).isEqualTo("a1b2c3");
        assertThat(p.callsign()).isEqualTo("UAL123");
        assertThat(p.altBaroFt()).isEqualTo(3200);
        assertThat(p.gsKt()).isEqualTo(168.4);
        assertThat(p.vrateFpm()).isEqualTo(-750);
        assertThat(p.onGround()).isFalse();
        assertThat(p.tReceived()).isEqualTo("2026-12-14T18:03:07.412Z");
    }

    @Test
    void fields_the_python_side_left_out_stay_null() {
        Map<String, String> h = full();
        h.remove("callsign");
        h.remove("alt_baro_ft");
        h.remove("vrate_fpm");
        h.put("on_ground", "1");
        Position p = HashMapper.toPosition(h).orElseThrow();
        assertThat(p.callsign()).isNull();
        assertThat(p.altBaroFt()).isNull();
        assertThat(p.vrateFpm()).isNull();
        assertThat(p.onGround()).isTrue();
    }

    @Test
    void a_missing_or_empty_hash_is_nothing() {
        assertThat(HashMapper.toPosition(null)).isEmpty();
        assertThat(HashMapper.toPosition(new HashMap<>())).isEmpty();
    }

    @Test
    void a_damaged_hash_is_skipped_not_thrown() {
        Map<String, String> h = full();
        h.put("lat", "not-a-number");
        assertThat(HashMapper.toPosition(h)).isEmpty();
        Map<String, String> bad = full();
        bad.put("icao24", "ZZZ");
        assertThat(HashMapper.toPosition(bad)).isEmpty();
    }
}
