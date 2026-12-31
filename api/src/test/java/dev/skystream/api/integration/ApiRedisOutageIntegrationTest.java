package dev.skystream.api.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.containers.GenericContainer;

/**
 * Redis is frozen in the middle of the test (Docker "pause": it stops answering, like a hung or
 * unreachable server). The history endpoints must keep answering from the database, the breaker
 * must open, and when Redis comes back everything must return to normal.
 *
 * <p>This class has its own Redis so that freezing it cannot disturb the other tests.
 */
@SpringBootTest(properties = {
        "skystream.api.live.enabled=false", // no Kafka broker in this test
        "spring.data.redis.timeout=500ms",
        "spring.data.redis.connect-timeout=500ms",
        "skystream.api.cache.breaker-failures=3",
        "skystream.api.cache.breaker-window-seconds=30",
        "skystream.api.cache.breaker-open-seconds=3"})
class ApiRedisOutageIntegrationTest {

    private static final GenericContainer<?> OWN_REDIS = Containers.newRedis();

    static {
        OWN_REDIS.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", Containers::jdbcUrl);
        registry.add("spring.datasource.username", () -> Containers.DB_USER);
        registry.add("spring.datasource.password", () -> Containers.DB_PASSWORD);
        registry.add("spring.data.redis.host", OWN_REDIS::getHost);
        registry.add("spring.data.redis.port", () -> OWN_REDIS.getMappedPort(6379));
    }

    @Autowired WebApplicationContext context;
    @Autowired JdbcClient jdbc;
    @Autowired MeterRegistry meters;

    private MockHttpServletResponse call(MockMvc mvc, String url, String... params) throws Exception {
        var request = get(url);
        for (int i = 0; i < params.length; i += 2) {
            request = request.param(params[i], params[i + 1]);
        }
        return mvc.perform(request).andReturn().getResponse();
    }

    private double breakerOpen() {
        return meters.get("skystream_api_redis_breaker_open").gauge().value();
    }

    private double count(String name, String... tags) {
        return meters.counter(name, tags).count();
    }

    @Test
    void tracks_survive_a_redis_outage_and_caching_resumes_afterwards() throws Exception {
        Fixtures.position(jdbc, "a00001", "OUT0001", 30.1, -97.6, 3000, -700, false, 6);
        Fixtures.position(jdbc, "a00001", "OUT0001", 30.2, -97.7, 2800, -700, false, 3);
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        assertThat(breakerOpen()).isEqualTo(0.0);
        // Warm up: open the Redis connection while Redis is healthy (another window, so the cache
        // key used below stays empty).
        assertThat(call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "29").getStatus())
                .isEqualTo(200);

        var docker = OWN_REDIS.getDockerClient();
        docker.pauseContainerCmd(OWN_REDIS.getContainerId()).exec();
        try {
            // Redis does not answer: the track still comes from the database.
            for (int i = 0; i < 3; i++) {
                MockHttpServletResponse r = call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "30");
                assertThat(r.getStatus()).as("call %d during the outage", i).isEqualTo(200);
                assertThat(r.getContentAsString()).contains("\"points\"");
            }
            assertThat(count("skystream_api_cache_requests", "endpoint", "track", "result", "error"))
                    .isGreaterThanOrEqualTo(1.0);
            assertThat(count("skystream_api_cache_fallbacks", "endpoint", "track"))
                    .isGreaterThanOrEqualTo(1.0);
            assertThat(breakerOpen()).isEqualTo(1.0); // the breaker has opened

            // With the breaker open Redis is not even tried: the answer is immediate.
            double bypassBefore = count("skystream_api_cache_requests", "endpoint", "track",
                    "result", "bypass");
            long start = System.nanoTime();
            assertThat(call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "30").getStatus())
                    .isEqualTo(200);
            long millis = (System.nanoTime() - start) / 1_000_000;
            assertThat(count("skystream_api_cache_requests", "endpoint", "track", "result", "bypass"))
                    .isGreaterThan(bypassBefore);
            assertThat(millis).as("answer time with the breaker open").isLessThan(400L);

            // The live endpoints have no database to fall back on: 503 as Problem Details.
            MockHttpServletResponse live = call(mvc, "/api/v1/aircraft/a00001");
            assertThat(live.getStatus()).isEqualTo(503);
            assertThat(live.getContentType()).startsWith("application/problem+json");
        } finally {
            docker.unpauseContainerCmd(OWN_REDIS.getContainerId()).exec();
        }

        // Redis is back: after the open time one probe request closes the breaker again.
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (breakerOpen() != 0.0 && System.nanoTime() < deadline) {
            Thread.sleep(1000);
            assertThat(call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "30").getStatus())
                    .isEqualTo(200);
        }
        assertThat(breakerOpen()).as("breaker closed after Redis returned").isEqualTo(0.0);

        double hitsBefore = count("skystream_api_cache_requests", "endpoint", "track", "result", "hit");
        call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "30");
        call(mvc, "/api/v1/aircraft/a00001/track", "minutes", "30");
        assertThat(count("skystream_api_cache_requests", "endpoint", "track", "result", "hit"))
                .isGreaterThan(hitsBefore); // caching works again
    }
}
