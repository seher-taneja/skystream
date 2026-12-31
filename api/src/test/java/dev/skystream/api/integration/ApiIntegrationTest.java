package dev.skystream.api.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The whole application against real Redis and TimescaleDB: live endpoints from Redis, history
 * endpoints from the database, the cache (a miss, then a hit), alerts and the OpenAPI document.
 */
@SpringBootTest(properties = "skystream.api.live.enabled=false") // no Kafka broker in this test
class ApiIntegrationTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Containers::jdbcUrl);
        registry.add("spring.datasource.username", () -> Containers.DB_USER);
        registry.add("spring.datasource.password", () -> Containers.DB_PASSWORD);
        registry.add("spring.data.redis.host", Containers.REDIS::getHost);
        registry.add("spring.data.redis.port", () -> Containers.REDIS.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    @Autowired StringRedisTemplate redis;
    @Autowired JdbcClient jdbc;
    @Autowired MeterRegistry meters;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).build();
    }

    private MockHttpServletResponse call(String url, String... params) throws Exception {
        var request = get(url);
        for (int i = 0; i < params.length; i += 2) {
            request = request.param(params[i], params[i + 1]);
        }
        return mvc.perform(request).andReturn().getResponse();
    }

    private static JsonNode body(MockHttpServletResponse r) throws Exception {
        return JSON.readTree(r.getContentAsString());
    }

    private static String text(JsonNode node) {
        return node.toString().replaceAll("^\"|\"$", "");
    }

    private double cache(String endpoint, String result) {
        return meters.counter("skystream_api_cache_requests", "endpoint", endpoint, "result", result)
                .count();
    }

    // ---- live endpoints (Redis) ---------------------------------------------------------

    @Test
    void the_box_returns_only_aircraft_inside_it() throws Exception {
        Fixtures.aircraft(redis, "b00001", "BOX0001", 30.50, -97.50, 5000);
        Fixtures.aircraft(redis, "b00002", "BOX0002", 40.00, -80.00, 5000); // far away
        MockHttpServletResponse r = call("/api/v1/aircraft", "bbox", "-98,30,-97,31");
        assertThat(r.getStatus()).isEqualTo(200);
        String json = r.getContentAsString();
        assertThat(json).contains("b00001");
        assertThat(json).doesNotContain("b00002");
        JsonNode plane = body(r).path("aircraft").get(0);
        assertThat(plane.path("alt_baro_ft").intValue()).isEqualTo(5000);
        assertThat(plane.path("on_ground").booleanValue()).isFalse();
        assertThat(plane.path("gs_kt").doubleValue()).isEqualTo(168.4);
    }

    @Test
    void one_aircraft_and_a_404_for_an_unknown_one() throws Exception {
        Fixtures.aircraft(redis, "b00003", "ONE0001", 35.5, -90.5, 3200); // outside the box test
        MockHttpServletResponse found = call("/api/v1/aircraft/b00003");
        assertThat(found.getStatus()).isEqualTo(200);
        assertThat(text(body(found).path("callsign"))).isEqualTo("ONE0001");

        MockHttpServletResponse missing = call("/api/v1/aircraft/b0ffff");
        assertThat(missing.getStatus()).isEqualTo(404);
        assertThat(missing.getContentType()).startsWith("application/problem+json");
    }

    @Test
    void search_finds_an_aircraft_by_callsign() throws Exception {
        Fixtures.aircraft(redis, "b00004", "SRCH777", 35.6, -90.6, 3200);
        MockHttpServletResponse r = call("/api/v1/search", "callsign", "srch777");
        assertThat(r.getStatus()).isEqualTo(200);
        assertThat(body(r).size()).isEqualTo(1);
        assertThat(text(body(r).get(0).path("icao24"))).isEqualTo("b00004");
        assertThat(body(call("/api/v1/search", "callsign", "NOSUCH1")).size()).isEqualTo(0);
    }

    // ---- history endpoints and the cache ------------------------------------------------

    @Test
    void a_track_is_read_from_the_database_then_served_from_the_cache() throws Exception {
        Fixtures.position(jdbc, "c00001", "TRK0001", 30.10, -97.60, 3000, -700, false, 6);
        Fixtures.position(jdbc, "c00001", "TRK0001", 30.11, -97.61, 2800, -700, false, 4);
        Fixtures.position(jdbc, "c00001", "TRK0001", 30.12, -97.62, 2600, -700, false, 2);
        redis.delete("cache:track:c00001:30");
        double missesBefore = cache("track", "miss");
        double hitsBefore = cache("track", "hit");

        MockHttpServletResponse first = call("/api/v1/aircraft/c00001/track", "minutes", "30");
        assertThat(first.getStatus()).isEqualTo(200);
        JsonNode points = body(first).path("points");
        assertThat(points.size()).isEqualTo(3);
        assertThat(points.get(0).path("alt_baro_ft").intValue()).isEqualTo(3000); // oldest first
        assertThat(points.get(2).path("alt_baro_ft").intValue()).isEqualTo(2600);
        assertThat(cache("track", "miss")).isEqualTo(missesBefore + 1);

        // the answer is now in Redis, with an expiry of 15 s plus 0 to 5 s
        assertThat(redis.hasKey("cache:track:c00001:30")).isTrue();
        Long ttl = redis.getExpire("cache:track:c00001:30");
        assertThat(ttl).isBetween(12L, 20L);

        MockHttpServletResponse second = call("/api/v1/aircraft/c00001/track", "minutes", "30");
        assertThat(second.getContentAsString()).isEqualTo(first.getContentAsString());
        assertThat(cache("track", "hit")).isEqualTo(hitsBefore + 1);
        assertThat(cache("track", "miss")).isEqualTo(missesBefore + 1); // no second miss
    }

    @Test
    void a_track_only_contains_the_requested_aircraft_and_window() throws Exception {
        Fixtures.position(jdbc, "c00002", "WIN0001", 30.1, -97.6, 3000, 0, false, 50); // too old
        Fixtures.position(jdbc, "c00002", "WIN0001", 30.2, -97.7, 3000, 0, false, 5);
        Fixtures.position(jdbc, "c00003", "OTH0001", 30.3, -97.8, 3000, 0, false, 5); // other plane
        MockHttpServletResponse r = call("/api/v1/aircraft/c00002/track", "minutes", "10");
        assertThat(body(r).path("points").size()).isEqualTo(1);
    }

    @Test
    void an_arriving_aircraft_appears_on_the_board_of_a_known_airport() throws Exception {
        Fixtures.airport(jdbc, "KTST", "Test Field", 30.00, -97.00, 500);
        // 3 nm north of the field, 2,000 ft above it, descending
        Fixtures.position(jdbc, "d00001", "ARR0001", 30.05, -97.00, 2500, -800, false, 1);
        // climbing out
        Fixtures.position(jdbc, "d00002", "DEP0001", 30.03, -97.02, 2000, 1500, false, 1);
        // far away
        Fixtures.position(jdbc, "d00003", "FAR0001", 35.00, -97.00, 2500, -800, false, 1);
        redis.delete("cache:board:KTST");

        MockHttpServletResponse r = call("/api/v1/airports/ktst/board");
        assertThat(r.getStatus()).isEqualTo(200);
        JsonNode board = body(r);
        assertThat(text(board.path("airport"))).isEqualTo("KTST");
        assertThat(board.path("arrivals").size()).isEqualTo(1);
        assertThat(text(board.path("arrivals").get(0).path("icao24"))).isEqualTo("d00001");
        assertThat(board.path("departures").size()).isEqualTo(1);
        assertThat(text(board.path("departures").get(0).path("icao24"))).isEqualTo("d00002");
    }

    @Test
    void an_unknown_airport_is_a_404_and_is_not_cached() throws Exception {
        MockHttpServletResponse r = call("/api/v1/airports/ZZZZ/board");
        assertThat(r.getStatus()).isEqualTo(404);
        assertThat(redis.hasKey("cache:board:ZZZZ")).isFalse();
    }

    // ---- alerts -----------------------------------------------------------------------

    @Test
    void alerts_can_be_filtered_by_status() throws Exception {
        jdbc.sql("DELETE FROM alerts").update();
        Fixtures.alert(jdbc, "go_around.e00001.20261225T100000Z", "go_around", "open", "e00001");
        Fixtures.alert(jdbc, "holding.e00002.20261225T100000Z", "holding", "updated", "e00002");
        Fixtures.alert(jdbc, "emergency_squawk.e00003.20261225T100000Z", "emergency_squawk", "closed",
                "e00003");

        assertThat(body(call("/api/v1/alerts")).size()).isEqualTo(2); // default: not closed
        assertThat(body(call("/api/v1/alerts", "status", "open")).size()).isEqualTo(2);
        MockHttpServletResponse closed = call("/api/v1/alerts", "status", "closed");
        assertThat(body(closed).size()).isEqualTo(1);
        assertThat(text(body(closed).get(0).path("kind"))).isEqualTo("emergency_squawk");
        assertThat(text(body(closed).get(0).path("status"))).isEqualTo("closed");
        assertThat(body(call("/api/v1/alerts", "status", "all")).size()).isEqualTo(3);
        assertThat(call("/api/v1/alerts", "status", "bogus").getStatus()).isEqualTo(400);
    }

    // ---- the OpenAPI document ----------------------------------------------------------

    @Test
    void the_openapi_document_lists_every_endpoint() throws Exception {
        MockHttpServletResponse r = call("/v3/api-docs");
        assertThat(r.getStatus()).isEqualTo(200);
        String json = r.getContentAsString();
        for (String path : new String[] {
                "/api/v1/aircraft", "/api/v1/aircraft/{icao24}", "/api/v1/aircraft/{icao24}/track",
                "/api/v1/airports/{icao}/board", "/api/v1/alerts", "/api/v1/search"}) {
            assertThat(json).as("path %s", path).contains("\"" + path + "\"");
        }
    }
}
