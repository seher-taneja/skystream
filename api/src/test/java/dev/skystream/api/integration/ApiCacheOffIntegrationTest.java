package dev.skystream.api.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import io.micrometer.core.instrument.MeterRegistry;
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

/** With skystream.api.cache.enabled=false the cached endpoints never touch Redis. */
@SpringBootTest(properties = {
        "skystream.api.cache.enabled=false",
        "skystream.api.live.enabled=false"}) // no Kafka broker in this test
class ApiCacheOffIntegrationTest {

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

    @Test
    void the_track_comes_from_the_database_every_time_and_redis_gets_no_cache_keys() throws Exception {
        Fixtures.position(jdbc, "f00001", "OFF0001", 30.1, -97.6, 3000, -700, false, 3);
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        for (String key : redis.keys("cache:*")) {
            redis.delete(key); // left over from the other test class sharing this Redis
        }
        double bypassBefore = meters.counter("skystream_api_cache_requests", "endpoint", "track",
                "result", "bypass").count();

        for (int i = 0; i < 3; i++) {
            MockHttpServletResponse r = mvc.perform(
                            get("/api/v1/aircraft/f00001/track").param("minutes", "30"))
                    .andReturn().getResponse();
            assertThat(r.getStatus()).isEqualTo(200);
            assertThat(r.getContentAsString()).contains("\"points\"");
        }

        assertThat(redis.keys("cache:*")).isEmpty();
        assertThat(meters.counter("skystream_api_cache_requests", "endpoint", "track",
                "result", "bypass").count()).isEqualTo(bypassBefore + 3);
        assertThat(meters.counter("skystream_api_cache_requests", "endpoint", "track",
                "result", "hit").count()).isEqualTo(0.0);
    }
}
