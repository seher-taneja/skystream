package dev.skystream.api.cache;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class CacheConfig {

    @Bean
    SingleFlight singleFlight() {
        return new SingleFlight();
    }

    @Bean
    CircuitBreaker redisBreaker(CacheProperties props, Clock clock, MeterRegistry registry) {
        CircuitBreaker breaker = new CircuitBreaker(props.breakerFailures(),
                Duration.ofSeconds(props.breakerWindowSeconds()),
                Duration.ofSeconds(props.breakerOpenSeconds()), clock);
        // 1 while Redis is being skipped, 0 otherwise (skystream_api_redis_breaker_open)
        Gauge.builder("skystream_api_redis_breaker_open", breaker,
                        b -> b.state() == CircuitBreaker.State.CLOSED ? 0 : 1)
                .register(registry);
        return breaker;
    }
}
