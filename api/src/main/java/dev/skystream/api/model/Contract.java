package dev.skystream.api.model;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The checks of schemas/position.v1.json and schemas/alert.v1.json, written once in Java.
 * Every record in this package calls them from its constructor, so an object that exists is valid.
 */
final class Contract {

    static final Pattern ICAO24 = Pattern.compile("^[0-9a-f]{6}$");
    static final Pattern CALLSIGN = Pattern.compile("^[A-Z0-9]{1,8}$");
    static final Pattern SQUAWK = Pattern.compile("^[0-7]{4}$");
    static final Pattern ALERT_ID = Pattern.compile("^[A-Za-z0-9:._-]{1,128}$");
    // RFC 3339 UTC, ending in Z, optional fraction of 1 to 6 digits.
    static final Pattern TIMESTAMP = Pattern.compile(
            "^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]"
                    + ":[0-5][0-9](\\.[0-9]{1,6})?Z$");

    static final Set<String> SOURCES = Set.of("opensky", "receiver", "replay");
    static final Set<String> POSITION_SOURCES = Set.of("adsb", "asterix", "mlat", "flarm");
    static final Set<String> KINDS =
            Set.of("emergency_squawk", "rapid_descent", "go_around", "holding");
    static final Set<String> SEVERITIES = Set.of("high", "medium", "low");
    static final Set<String> STATUSES = Set.of("open", "updated", "closed");

    private Contract() {}

    static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalArgumentException(message);
        }
    }

    static <T> T required(T value, String field) {
        require(value != null, field + " is required");
        return value;
    }

    static String pattern(String value, Pattern pattern, String field) {
        require(value != null && pattern.matcher(value).matches(), field + " is not valid");
        return value;
    }

    /** Null is allowed; an empty or malformed string is not. */
    static String optionalPattern(String value, Pattern pattern, String field) {
        return value == null ? null : pattern(value, pattern, field);
    }

    static String oneOf(String value, Set<String> allowed, String field) {
        require(value != null && allowed.contains(value), field + " must be one of " + allowed);
        return value;
    }

    static String optionalOneOf(String value, Set<String> allowed, String field) {
        return value == null ? null : oneOf(value, allowed, field);
    }

    /** The pattern accepts 30 February; Instant.parse does not. */
    static String timestamp(String value, String field) {
        pattern(value, TIMESTAMP, field);
        try {
            Instant.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(field + " is not a real date and time", e);
        }
        return value;
    }

    static String optionalTimestamp(String value, String field) {
        return value == null ? null : timestamp(value, field);
    }

    static void range(Number value, double min, double max, String field) {
        if (value != null) {
            double v = value.doubleValue();
            require(v >= min && v <= max, field + " must be between " + min + " and " + max);
        }
    }
}
