package dev.skystream.api.live;

import dev.skystream.api.cache.CircuitBreaker;
import dev.skystream.api.config.ApiProperties;
import dev.skystream.api.store.LiveState;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;

/** Builds the live-update objects and decides which threads run them. */
@Configuration
@EnableWebSocket
class LiveConfig {

    private static final Logger LOG = LoggerFactory.getLogger(LiveConfig.class);

    @Bean
    LiveMap liveMap(Clock clock, LiveProperties props) {
        return new LiveMap(clock, Duration.ofSeconds(props.aircraftTtlSeconds()));
    }

    @Bean
    LiveMetrics liveMetrics(MeterRegistry registry) {
        return new LiveMetrics(registry);
    }

    /**
     * The threads, wrapped in one bean on purpose: a bean of type Executor would make Spring Boot
     * drop its own default executor.
     *
     * @param flushes one virtual thread per flush, so a slow browser blocks only its own
     * @param timer   one thread that starts the ticks, pings and expiry sweeps
     */
    record LiveThreads(ExecutorService flushes, ScheduledExecutorService timer)
            implements AutoCloseable {

        @Override
        public void close() {
            timer.shutdownNow();
            flushes.shutdownNow();
        }
    }

    @Bean
    LiveThreads liveThreads() {
        return new LiveThreads(
                Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("live-flush-", 0).factory()),
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform().name("live-scheduler").daemon().factory()));
    }

    @Bean
    LiveHub liveHub(LiveMap map, LiveState redis, CircuitBreaker breaker, LiveMetrics metrics,
            Clock clock, LiveThreads threads, LiveProperties props, ApiProperties limits) {
        return new LiveHub(map, new RedisSnapshotSource(redis, breaker, limits.maxAircraftPerBox()),
                metrics, clock, threads.flushes(), props, limits.maxBoxDegrees());
    }

    /** Starts the timers once the application is ready, and never before the hub exists. */
    @EventListener
    void start(ApplicationReadyEvent ready) {
        LiveHub hub = ready.getApplicationContext().getBean(LiveHub.class);
        LiveProperties props = ready.getApplicationContext().getBean(LiveProperties.class);
        ScheduledExecutorService timer =
                ready.getApplicationContext().getBean(LiveThreads.class).timer();
        every(timer, props.tickMs(), hub::tick);
        every(timer, props.pingSeconds() * 1000L, hub::pingAll);
        every(timer, props.expirySweepSeconds() * 1000L, hub::expire);
    }

    /** An exception would silently cancel a scheduled task for good, so it is caught and logged. */
    private static void every(ScheduledExecutorService timer, long millis, Runnable task) {
        timer.scheduleAtFixedRate(() -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                LOG.error("a live-update task failed; it runs again next time", e);
            }
        }, millis, millis, TimeUnit.MILLISECONDS);
    }

    @Bean
    WebSocketConfigurer liveSocket(LiveHub hub, LiveProperties props) {
        return registry -> registry.addHandler(new LiveSocketHandler(hub, props), "/ws/live")
                .setAllowedOrigins(props.allowedOrigins().toArray(String[]::new));
    }
}
