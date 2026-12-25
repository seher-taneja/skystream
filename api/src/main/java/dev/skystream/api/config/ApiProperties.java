package dev.skystream.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Limits for requests, all changeable with environment variables such as
 * SKYSTREAM_API_MAX_BOX_DEGREES.
 *
 * @param maxBoxDegrees       widest and tallest box (degrees) a client may ask for
 * @param maxAircraftPerBox   most aircraft returned for one box
 * @param defaultTrackMinutes track length when the client does not say
 * @param maxTrackMinutes     longest track a client may ask for
 * @param maxTrackPoints      most points returned for one track
 * @param maxAlerts           most alerts returned
 * @param maxSearchResults    most aircraft returned by a callsign search
 */
@ConfigurationProperties(prefix = "skystream.api")
public record ApiProperties(
        @DefaultValue("10.0") double maxBoxDegrees,
        @DefaultValue("5000") int maxAircraftPerBox,
        @DefaultValue("30") int defaultTrackMinutes,
        @DefaultValue("120") int maxTrackMinutes,
        @DefaultValue("5000") int maxTrackPoints,
        @DefaultValue("200") int maxAlerts,
        @DefaultValue("50") int maxSearchResults) {}
