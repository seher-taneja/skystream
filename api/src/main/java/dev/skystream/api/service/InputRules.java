package dev.skystream.api.service;

import dev.skystream.api.config.ApiProperties;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/** Every check on what a client sends, in one place, so the limits are easy to find and test. */
@Component
public class InputRules {

    private static final Pattern ICAO24 = Pattern.compile("^[0-9a-f]{6}$");
    private static final Pattern CALLSIGN = Pattern.compile("^[A-Z0-9]{2,8}$");
    private static final Pattern AIRPORT = Pattern.compile("^[A-Z0-9-]{2,8}$");

    private final ApiProperties limits;

    public InputRules(ApiProperties limits) {
        this.limits = limits;
    }

    public ApiProperties limits() {
        return limits;
    }

    public GeoBox box(String raw) {
        return GeoBox.parse(raw, limits.maxBoxDegrees());
    }

    /** Six hex characters, any case in, lower case out. */
    public String icao24(String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if (!ICAO24.matcher(value).matches()) {
            throw new InvalidRequestException("icao24 must be six hexadecimal characters");
        }
        return value;
    }

    /** Two to eight letters or digits, upper-cased. */
    public String callsign(String raw) {
        String value = raw == null ? "" : raw.trim().toUpperCase(Locale.ROOT);
        if (!CALLSIGN.matcher(value).matches()) {
            throw new InvalidRequestException("callsign must be 2 to 8 letters or digits");
        }
        return value;
    }

    /** An airport ident such as KAUS: 2 to 8 letters, digits or dashes, upper-cased. */
    public String airport(String raw) {
        String value = raw == null ? "" : raw.trim().toUpperCase(Locale.ROOT);
        if (!AIRPORT.matcher(value).matches()) {
            throw new InvalidRequestException("airport must be an ident such as KAUS");
        }
        return value;
    }

    /** Whole minutes, 1 up to the configured maximum; a missing value means the default. */
    public int minutes(String raw) {
        if (raw == null || raw.isBlank()) {
            return limits.defaultTrackMinutes();
        }
        int minutes;
        try {
            minutes = Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new InvalidRequestException("minutes must be a whole number");
        }
        if (minutes < 1 || minutes > limits.maxTrackMinutes()) {
            throw new InvalidRequestException(
                    "minutes must be between 1 and " + limits.maxTrackMinutes());
        }
        return minutes;
    }

    /** open (not yet closed, so open or updated), closed, or all. Default open. */
    public AlertFilter alertStatus(String raw) {
        if (raw == null || raw.isBlank()) {
            return AlertFilter.OPEN;
        }
        return switch (raw.trim().toLowerCase(Locale.ROOT)) {
            case "open" -> AlertFilter.OPEN;
            case "closed" -> AlertFilter.CLOSED;
            case "all" -> AlertFilter.ALL;
            default -> throw new InvalidRequestException("status must be open, closed or all");
        };
    }

    public enum AlertFilter { OPEN, CLOSED, ALL }
}
