package dev.skystream.api.service;

import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.service.BoardBuilder.AirportInfo;
import dev.skystream.api.service.BoardBuilder.Observation;
import java.util.List;
import org.junit.jupiter.api.Test;

class BoardBuilderTest {

    // KAUS: 30.1945, -97.6699, field elevation 542 ft
    private static final AirportInfo KAUS = new AirportInfo("KAUS", "Austin-Bergstrom", 30.1945, -97.6699, 542);

    private static Observation obs(String id, double lat, double lon, Integer alt, Integer vrate, boolean ground) {
        return new Observation(id, "CS" + id, lat, lon, alt, vrate, ground, "2026-12-14T18:03:05Z");
    }

    @Test
    void a_descending_aircraft_below_10000_ft_is_arriving() {
        var result = BoardBuilder.build(KAUS, List.of(obs("a", 30.30, -97.60, 3000, -700, false)));
        assertThat(result.arrivals()).hasSize(1);
        assertThat(result.departures()).isEmpty();
        assertThat(result.arrivals().get(0).icao24()).isEqualTo("a");
    }

    @Test
    void a_climbing_aircraft_below_10000_ft_is_departing() {
        var result = BoardBuilder.build(KAUS, List.of(obs("b", 30.25, -97.70, 2500, 1800, false)));
        assertThat(result.departures()).hasSize(1);
        assertThat(result.arrivals()).isEmpty();
    }

    @Test
    void level_flight_a_slow_climb_and_missing_vertical_rate_are_not_listed() {
        var result = BoardBuilder.build(KAUS, List.of(
                obs("c", 30.30, -97.60, 3000, 0, false),
                obs("d", 30.30, -97.60, 3000, 250, false),
                obs("e", 30.30, -97.60, 3000, null, false),
                obs("f", 30.30, -97.60, null, -800, false)));
        assertThat(result.arrivals()).isEmpty();
        assertThat(result.departures()).isEmpty();
    }

    @Test
    void high_altitude_traffic_overhead_is_not_listed() {
        var result = BoardBuilder.build(KAUS, List.of(obs("g", 30.30, -97.60, 35000, -1500, false)));
        assertThat(result.arrivals()).isEmpty();
    }

    @Test
    void aircraft_more_than_30_nm_away_are_not_listed() {
        // one degree of latitude is 60 nm
        var result = BoardBuilder.build(KAUS, List.of(obs("h", 30.80, -97.67, 3000, -700, false)));
        assertThat(result.arrivals()).isEmpty();
    }

    @Test
    void aircraft_on_the_ground_near_the_field_are_listed_separately() {
        var result = BoardBuilder.build(KAUS, List.of(
                obs("i", 30.20, -97.67, 542, 0, true),
                obs("j", 30.60, -97.67, 542, 0, true)));
        assertThat(result.onGround()).extracting("icao24").containsExactly("i");
    }

    @Test
    void entries_are_sorted_nearest_first() {
        var result = BoardBuilder.build(KAUS, List.of(
                obs("far", 30.50, -97.60, 5000, -800, false),
                obs("near", 30.30, -97.60, 2000, -700, false)));
        assertThat(result.arrivals()).extracting("icao24").containsExactly("near", "far");
    }

    @Test
    void altitude_is_judged_above_the_field_not_above_the_sea() {
        AirportInfo denver = new AirportInfo("KDEN", "Denver", 39.8561, -104.6737, 5434);
        // 14,000 ft above the sea is only 8,566 ft above Denver: still counts
        var result = BoardBuilder.build(denver, List.of(obs("k", 39.90, -104.60, 14000, -900, false)));
        assertThat(result.arrivals()).hasSize(1);
    }
}
