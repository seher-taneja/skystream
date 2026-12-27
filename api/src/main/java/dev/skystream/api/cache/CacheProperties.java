package dev.skystream.api.cache;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Cache settings (environment variables such as SKYSTREAM_API_CACHE_ENABLED).
 *
 * @param enabled             false = never touch Redis for cached endpoints (for the on/off
 *                            measurement in Milestone 9)
 * @param trackTtlSeconds     base expiry of a cached track
 * @param boardTtlSeconds     base expiry of a cached airport board
 * @param jitterSeconds       a random 0 to this many seconds is added to every expiry
 * @param breakerFailures     Redis failures within the window that open the breaker
 * @param breakerWindowSeconds the window in which failures are counted
 * @param breakerOpenSeconds  how long the breaker stays open before one probe request is allowed
 */
@ConfigurationProperties(prefix = "skystream.api.cache")
public record CacheProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("15") int trackTtlSeconds,
        @DefaultValue("20") int boardTtlSeconds,
        @DefaultValue("5") int jitterSeconds,
        @DefaultValue("5") int breakerFailures,
        @DefaultValue("10") int breakerWindowSeconds,
        @DefaultValue("15") int breakerOpenSeconds) {}
