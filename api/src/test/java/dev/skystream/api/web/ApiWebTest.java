package dev.skystream.api.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import dev.skystream.api.cache.CacheAside;
import dev.skystream.api.cache.CacheMetrics;
import dev.skystream.api.cache.CacheProperties;
import dev.skystream.api.cache.CacheStore;
import dev.skystream.api.cache.CircuitBreaker;
import dev.skystream.api.cache.SingleFlight;
import dev.skystream.api.config.ApiProperties;
import dev.skystream.api.model.Alert;
import dev.skystream.api.model.Position;
import dev.skystream.api.model.TrackPoint;
import dev.skystream.api.service.AircraftService;
import dev.skystream.api.service.AlertService;
import dev.skystream.api.service.BoardBuilder;
import dev.skystream.api.service.BoardService;
import dev.skystream.api.service.GeoBox;
import dev.skystream.api.service.InputRules;
import dev.skystream.api.service.InputRules.AlertFilter;
import dev.skystream.api.service.TrackService;
import dev.skystream.api.store.HistoryStore;
import dev.skystream.api.store.LiveState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Web-layer tests: the real controllers, services and error handler, with the stores replaced by
 * in-memory fakes (no Spring Boot, no database, no Redis). They check what a client sees: status
 * codes, JSON field names and Problem Details (RFC 9457) for bad input.
 */
class ApiWebTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final Position PLANE = new Position(1, "a1b2c3", "UAL123", "opensky", "adsb",
            30.1945, -97.6699, 3200, 3375, 168.4, 176.0, -750, false, "4271",
            "2026-12-25T12:00:00Z", "2026-12-25T12:00:01Z");

    // ---- fakes ------------------------------------------------------------------------

    private static final class FakeLive implements LiveState {
        @Override
        public List<Position> inBox(GeoBox box, int limit) {
            return box.contains(PLANE.lat(), PLANE.lon()) ? List.of(PLANE) : List.of();
        }

        @Override
        public Optional<Position> byIcao24(String icao24) {
            return icao24.equals(PLANE.icao24()) ? Optional.of(PLANE) : Optional.empty();
        }

        @Override
        public List<Position> byCallsign(String callsign, int limit) {
            return callsign.equals(PLANE.callsign()) ? List.of(PLANE) : List.of();
        }
    }

    private static final class FakeHistory implements HistoryStore {
        @Override
        public List<TrackPoint> track(String icao24, Instant from, int limit) {
            return List.of(new TrackPoint("2026-12-25T11:59:00Z", 30.1, -97.6, 3000, 160.0, 175.0,
                    -700, false));
        }

        @Override
        public Optional<BoardBuilder.AirportInfo> airport(String ident) {
            return ident.equals("KAUS")
                    ? Optional.of(new BoardBuilder.AirportInfo("KAUS", "Austin", 30.1945, -97.6699, 542))
                    : Optional.empty();
        }

        @Override
        public List<BoardBuilder.Observation> latestNear(double minLat, double maxLat,
                double minLon, double maxLon, Instant since) {
            return List.of();
        }

        @Override
        public List<Alert> alerts(AlertFilter filter, int limit) {
            return List.of(new Alert(1, "go_around.a1b2c3.20261225T120000Z", "go_around", "medium",
                    "open", "a1b2c3", "UAL123", "2026-12-25T12:00:00Z", "2026-12-25T12:00:30Z", null,
                    30.19, -97.67, "Went around at KAUS runway 17L."));
        }
    }

    // ---- wiring -----------------------------------------------------------------------

    private final MockMvc mvc = build();

    private static MockMvc build() {
        InputRules rules = new InputRules(new ApiProperties(10.0, 5000, 30, 120, 5000, 200, 50));
        Clock clock = Clock.fixed(Instant.parse("2026-12-25T12:05:00Z"), ZoneOffset.UTC);
        FakeLive live = new FakeLive();
        FakeHistory history = new FakeHistory();
        // cache switched off: these tests are about the web layer, not about Redis
        CacheProperties cacheOff = new CacheProperties(false, 15, 20, 5, 5, 10, 15);
        CacheStore neverUsed = new CacheStore() {
            @Override
            public String get(String key) {
                throw new AssertionError("the cache is off; Redis must not be used");
            }

            @Override
            public void put(String key, String value, Duration ttl) {
                throw new AssertionError("the cache is off; Redis must not be used");
            }
        };
        CacheAside cache = new CacheAside(neverUsed,
                new CircuitBreaker(5, Duration.ofSeconds(10), Duration.ofSeconds(15), clock),
                new SingleFlight(), new CacheMetrics(new SimpleMeterRegistry()), cacheOff);
        return MockMvcBuilders
                .standaloneSetup(
                        new AircraftController(new AircraftService(live, rules),
                                new TrackService(history, rules, clock, cache, cacheOff)),
                        new AirportController(new BoardService(history, rules, clock, cache, cacheOff)),
                        new AlertController(new AlertService(history, rules)))
                .setControllerAdvice(new ProblemExceptionHandler())
                .build();
    }

    private MockHttpServletResponse call(String url, String... params) throws Exception {
        var request = get(url);
        for (int i = 0; i < params.length; i += 2) {
            request = request.param(params[i], params[i + 1]);
        }
        return mvc.perform(request).andReturn().getResponse();
    }

    private static JsonNode body(MockHttpServletResponse response) throws Exception {
        return JSON.readTree(response.getContentAsString());
    }

    private static String text(JsonNode node) {
        return node.toString().replaceAll("^\"|\"$", "");
    }

    private static void assertProblem(MockHttpServletResponse r, int status, String type)
            throws Exception {
        assertThat(r.getStatus()).isEqualTo(status);
        assertThat(r.getContentType()).startsWith("application/problem+json");
        JsonNode problem = body(r);
        assertThat(problem.path("status").intValue()).isEqualTo(status);
        assertThat(text(problem.path("type"))).isEqualTo("https://skystream.dev/problems/" + type);
        assertThat(text(problem.path("detail")).length()).isGreaterThanOrEqualTo(5);
    }

    // ---- good requests ------------------------------------------------------------------

    @Test
    void aircraft_in_a_box_uses_the_schema_field_names() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft", "bbox", "-98.5,29.5,-96.5,31.0");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode json = body(r);
        assertThat(json.path("count").intValue()).isEqualTo(1);
        assertThat(json.path("truncated").booleanValue()).isFalse();
        JsonNode plane = json.path("aircraft").get(0);
        assertThat(text(plane.path("icao24"))).isEqualTo("a1b2c3");
        assertThat(plane.path("alt_baro_ft").intValue()).isEqualTo(3200);
        assertThat(plane.path("on_ground").booleanValue()).isFalse();
        assertThat(text(plane.path("t_position"))).isEqualTo("2026-12-25T12:00:00Z");
        assertThat(plane.path("schema_version").intValue()).isEqualTo(1);
    }

    @Test
    void an_empty_box_is_an_empty_list_not_an_error() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft", "bbox", "10,10,11,11");
        assertThat(r.getStatus()).isEqualTo(200);
        assertThat(body(r).path("count").intValue()).isEqualTo(0);
    }

    @Test
    void one_aircraft_by_address_in_any_case() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft/A1B2C3");
        assertThat(r.getStatus()).isEqualTo(200);
        assertThat(text(body(r).path("callsign"))).isEqualTo("UAL123");
    }

    @Test
    void a_track_has_points_oldest_first_and_echoes_the_minutes() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft/a1b2c3/track", "minutes", "45");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode json = body(r);
        assertThat(json.path("minutes").intValue()).isEqualTo(45);
        assertThat(json.path("points").size()).isEqualTo(1);
        assertThat(json.path("points").get(0).path("alt_baro_ft").intValue()).isEqualTo(3000);
    }

    @Test
    void search_finds_by_callsign_in_any_case() throws Exception {
        MockHttpServletResponse r = call("/api/v1/search", "callsign", "ual123");
        assertThat(r.getStatus()).isEqualTo(200);
        assertThat(body(r).size()).isEqualTo(1);
    }

    @Test
    void a_board_for_a_known_airport() throws Exception {
        MockHttpServletResponse r = call("/api/v1/airports/kaus/board");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode json = body(r);
        assertThat(text(json.path("airport"))).isEqualTo("KAUS");
        assertThat(json.path("arrivals").isArray()).isTrue();
        assertThat(json.path("departures").isArray()).isTrue();
    }

    @Test
    void alerts_come_back_in_the_alert_schema_shape() throws Exception {
        MockHttpServletResponse r = call("/api/v1/alerts");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode first = body(r).get(0);
        assertThat(text(first.path("kind"))).isEqualTo("go_around");
        assertThat(text(first.path("t_start"))).isEqualTo("2026-12-25T12:00:00Z");
        assertThat(text(first.path("reason"))).startsWith("Went around");
    }

    // ---- bad requests: Problem Details ----------------------------------------------------

    @Test
    void a_malformed_box_is_a_400_problem() throws Exception {
        assertProblem(call("/api/v1/aircraft", "bbox", "1,2,3"), 400, "invalid-request");
        assertProblem(call("/api/v1/aircraft", "bbox", "a,b,c,d"), 400, "invalid-request");
        assertProblem(call("/api/v1/aircraft", "bbox", "5,5,4,6"), 400, "invalid-request");
    }

    @Test
    void a_box_bigger_than_the_limit_is_a_400_problem() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft", "bbox", "-120,20,-90,40");
        assertProblem(r, 400, "invalid-request");
        assertThat(text(body(r).path("detail"))).contains("at most 10.0 degrees");
    }

    @Test
    void a_missing_box_is_a_400_problem() throws Exception {
        MockHttpServletResponse r = call("/api/v1/aircraft");
        assertThat(r.getStatus()).isEqualTo(400);
        assertThat(r.getContentType()).startsWith("application/problem+json");
    }

    @Test
    void a_bad_icao24_is_a_400_problem() throws Exception {
        assertProblem(call("/api/v1/aircraft/xyz"), 400, "invalid-request");
        assertProblem(call("/api/v1/aircraft/a1b2c3d/track"), 400, "invalid-request");
    }

    @Test
    void bad_minutes_are_a_400_problem() throws Exception {
        assertProblem(call("/api/v1/aircraft/a1b2c3/track", "minutes", "0"), 400, "invalid-request");
        assertProblem(call("/api/v1/aircraft/a1b2c3/track", "minutes", "121"), 400, "invalid-request");
        assertProblem(call("/api/v1/aircraft/a1b2c3/track", "minutes", "ten"), 400, "invalid-request");
    }

    @Test
    void a_bad_callsign_or_alert_status_is_a_400_problem() throws Exception {
        assertProblem(call("/api/v1/search", "callsign", "X"), 400, "invalid-request");
        assertProblem(call("/api/v1/alerts", "status", "bogus"), 400, "invalid-request");
    }

    @Test
    void an_unknown_aircraft_or_airport_is_a_404_problem() throws Exception {
        assertProblem(call("/api/v1/aircraft/ffffff"), 404, "not-found");
        assertProblem(call("/api/v1/airports/ZZZZ/board"), 404, "not-found");
    }
}
