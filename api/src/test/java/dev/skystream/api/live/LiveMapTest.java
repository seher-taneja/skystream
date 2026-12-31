package dev.skystream.api.live;

import static dev.skystream.api.live.LiveFixtures.AUSTIN;
import static dev.skystream.api.live.LiveFixtures.T0;
import static dev.skystream.api.live.LiveFixtures.position;
import static org.assertj.core.api.Assertions.assertThat;

import dev.skystream.api.service.GeoBox;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

class LiveMapTest {

    private final LiveFixtures.TestClock clock = new LiveFixtures.TestClock();
    private final LiveMap map = new LiveMap(clock, Duration.ofMinutes(6));

    private List<String> inside(GeoBox box) {
        return map.inBox(box).stream().map(e -> e.position().icao24()).sorted().toList();
    }

    @Test
    void an_older_or_equal_position_never_replaces_a_newer_one() {
        assertThat(map.update(position("a00001", 30.2, -97.7, T0))).isTrue();
        long version = map.version();
        assertThat(map.update(position("a00001", 30.9, -97.0, T0.minusSeconds(10)))).isFalse();
        assertThat(map.update(position("a00001", 30.9, -97.0, T0))).isFalse(); // a duplicate
        assertThat(map.inBox(AUSTIN).getFirst().position().lat()).isEqualTo(30.2);
        assertThat(map.version()).isEqualTo(version); // nothing changed, nothing to send
    }

    @Test
    void the_box_is_checked_exactly_not_by_square() {
        map.update(position("a00001", 29.6, -97.7, T0));
        map.update(position("a00002", 29.4, -97.7, T0)); // same 1-degree square, outside the box
        assertThat(inside(AUSTIN)).containsExactly("a00001");
    }

    @Test
    void an_aircraft_that_changes_square_is_found_only_in_the_new_one() {
        map.update(position("a00001", 30.5, -97.5, T0));
        map.update(position("a00001", 40.5, -80.5, T0.plusSeconds(5)));
        assertThat(inside(AUSTIN)).isEmpty();
        assertThat(inside(GeoBox.of(-81, 40, -80, 41, 10))).containsExactly("a00001");
    }

    @Test
    void the_edges_of_the_world_work() {
        map.update(position("a00001", 90, 180, T0));
        map.update(position("a00002", -90, -180, T0));
        assertThat(inside(GeoBox.of(175, 85, 180, 90, 10))).containsExactly("a00001");
        assertThat(inside(GeoBox.of(-180, -90, -175, -85, 10))).containsExactly("a00002");
    }

    @Test
    void stale_aircraft_expire_and_stale_reports_are_not_added() {
        map.update(position("a00001", 30.2, -97.7, T0));
        clock.advance(Duration.ofMinutes(4));
        map.update(position("a00002", 30.3, -97.7, clock.instant()));
        clock.advance(Duration.ofMinutes(3));
        assertThat(map.expire()).isEqualTo(1);
        assertThat(inside(AUSTIN)).containsExactly("a00002");
        assertThat(map.update(position("a00003", 30.2, -97.7, T0))).isFalse();
    }

    @Test
    void a_report_without_a_callsign_keeps_the_known_one() {
        map.update(position("a00001", "SWA42", 30.2, -97.7, T0, T0));
        map.update(position("a00001", null, 30.3, -97.7, T0.plusSeconds(5), T0.plusSeconds(5)));
        var now = map.inBox(AUSTIN).getFirst().position();
        assertThat(now.callsign()).isEqualTo("SWA42");
        assertThat(now.lat()).isEqualTo(30.3);
    }

    @Test
    void racing_threads_leave_the_newest_position_and_a_correct_index() throws Exception {
        List<Integer> seconds = new ArrayList<>();
        for (int i = 0; i < 2000; i++) {
            seconds.add(i);
        }
        Collections.shuffle(seconds, new Random(7));
        try (var pool = Executors.newFixedThreadPool(8)) {
            for (int s : seconds) {
                // Even seconds in the Austin box, odd ones far away; the newest (1999) is far away.
                pool.submit(() -> map.update(s % 2 == 0
                        ? position("a00001", 30.5, -97.5, T0.plusSeconds(s))
                        : position("a00001", 40.5, -80.5, T0.plusSeconds(s))));
            }
        }
        assertThat(inside(AUSTIN)).isEmpty();
        var found = map.inBox(GeoBox.of(-81, 40, -80, 41, 10));
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().tPosition()).isEqualTo(T0.plusSeconds(1999));
    }
}
