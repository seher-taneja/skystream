package dev.skystream.api.live;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings for live updates (environment variables such as SKYSTREAM_API_LIVE_TICK_MS).
 *
 * @param enabled           false = do not read Kafka (used by tests that have no broker)
 * @param instanceId        part of the Kafka group ID; empty = a random one at every start
 * @param tickMs            how often each browser gets what changed
 * @param pingSeconds       how often each browser gets a ping
 * @param expirySweepSeconds how often stale aircraft are removed
 * @param aircraftTtlSeconds an aircraft whose last position is older than this is gone (the same
 *                          6 minutes as the Redis expiry)
 * @param alertQueueSize    alerts that may wait for one browser before it is disconnected
 * @param maxMessageChars   longest message a browser may send
 * @param sendTimeLimitMs   a browser that cannot take one message in this time is disconnected
 * @param sendBufferBytes   buffer limit of the session decorator
 * @param allowedOrigins    other websites that may connect; the page's own address always may
 */
@ConfigurationProperties(prefix = "skystream.api.live")
public record LiveProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("") String instanceId,
        @DefaultValue("250") int tickMs,
        @DefaultValue("15") int pingSeconds,
        @DefaultValue("30") int expirySweepSeconds,
        @DefaultValue("360") int aircraftTtlSeconds,
        @DefaultValue("100") int alertQueueSize,
        @DefaultValue("4096") int maxMessageChars,
        @DefaultValue("10000") int sendTimeLimitMs,
        @DefaultValue("1048576") int sendBufferBytes,
        @DefaultValue({}) List<String> allowedOrigins) {}
