package dev.skystream.api.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The contract test: the same sample files the Python side is tested with (schemas/samples) must
 * be accepted or refused by the Java records in the same way.
 *
 * <p>Valid samples are read into a record and written back; the result must say the same thing
 * (a missing optional field and an explicit null mean the same). Invalid samples must be refused.
 */
class ContractTest {

    private static final Path SAMPLES = Path.of("..", "schemas", "samples");
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final List<String> POSITION_FIELDS = List.of(
            "schema_version", "icao24", "callsign", "source", "position_source", "lat", "lon",
            "alt_baro_ft", "alt_geo_ft", "gs_kt", "track_deg", "vrate_fpm", "on_ground", "squawk",
            "t_position", "t_received");
    private static final List<String> ALERT_FIELDS = List.of(
            "schema_version", "alert_id", "kind", "severity", "status", "icao24", "callsign",
            "t_start", "t_updated", "t_closed", "lat", "lon", "reason");

    static Stream<Path> validPositions() throws IOException {
        return files("valid");
    }

    static Stream<Path> invalidPositions() throws IOException {
        return files("invalid");
    }

    static Stream<Path> validAlerts() throws IOException {
        return files("alert_valid");
    }

    static Stream<Path> invalidAlerts() throws IOException {
        return files("alert_invalid");
    }

    private static Stream<Path> files(String folder) throws IOException {
        try (Stream<Path> list = Files.list(SAMPLES.resolve(folder))) {
            return list.filter(p -> p.toString().endsWith(".json")).sorted().toList().stream();
        }
    }

    @Test
    void the_sample_folders_are_where_the_test_expects_them() throws IOException {
        assertThat(validPositions().count()).isGreaterThanOrEqualTo(9);
        assertThat(invalidPositions().count()).isGreaterThanOrEqualTo(20);
        assertThat(validAlerts().count()).isGreaterThanOrEqualTo(4);
        assertThat(invalidAlerts().count()).isGreaterThanOrEqualTo(3);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("validPositions")
    void a_valid_position_sample_survives_a_round_trip(Path sample) throws IOException {
        String json = Files.readString(sample);
        Position position = MAPPER.readValue(json, Position.class);
        assertSameMeaning(json, MAPPER.writeValueAsString(position), POSITION_FIELDS);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidPositions")
    void an_invalid_position_sample_is_refused(Path sample) throws IOException {
        String json = Files.readString(sample);
        assertThat(refused(json, Position.class, POSITION_FIELDS, "alt_baro_ft", "on_ground"))
                .as("%s should be refused", sample.getFileName())
                .isTrue();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("validAlerts")
    void a_valid_alert_sample_survives_a_round_trip(Path sample) throws IOException {
        String json = Files.readString(sample);
        Alert alert = MAPPER.readValue(json, Alert.class);
        assertSameMeaning(json, MAPPER.writeValueAsString(alert), ALERT_FIELDS);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidAlerts")
    void an_invalid_alert_sample_is_refused(Path sample) throws IOException {
        assertThat(refused(Files.readString(sample), Alert.class, ALERT_FIELDS)).isTrue();
    }

    @Test
    void a_record_cannot_be_built_with_a_bad_value_even_without_json() {
        assertThatThrownBy(() -> new Position(1, "A1B2C3", null, "opensky", null, 0.0, 0.0, null,
                null, null, null, null, false, null, "2026-12-14T18:03:05Z", "2026-12-14T18:03:05Z"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("icao24");
    }

    // ---- helpers ------------------------------------------------------------------------

    /**
     * True when `json` breaks the contract: a field the schema does not list, a wrong JSON type, or
     * a value the record refuses. Jackson turns the text "3200" into the number
     * 3200 and "false" into false, which the JSON Schema forbids, so for the named fields the
     * JSON type is also checked directly.
     */
    private static boolean refused(
            String json, Class<?> type, List<String> allowedFields, String... strictFields) {
        // Jackson 3 ignores unknown fields unless told otherwise; the schema forbids them
        // (additionalProperties: false), so they are checked by name here.
        Map<?, ?> raw = MAPPER.readValue(json, Map.class);
        for (Object key : raw.keySet()) {
            if (!allowedFields.contains(String.valueOf(key))) {
                return true;
            }
        }
        JsonNode tree = MAPPER.readTree(json);
        for (String field : strictFields) {
            JsonNode value = tree.path(field);
            if (value.isMissingNode() || value.isNull()) {
                continue;
            }
            boolean rightType = field.equals("on_ground") ? value.isBoolean() : value.isIntegralNumber();
            if (!rightType) {
                return true;
            }
        }
        try {
            MAPPER.readValue(json, type);
            return false;
        } catch (RuntimeException e) {
            return true;
        }
    }

    private static void assertSameMeaning(String original, String written, List<String> fields) {
        JsonNode a = MAPPER.readTree(original);
        JsonNode b = MAPPER.readTree(written);
        for (String field : fields) {
            JsonNode x = a.path(field);
            JsonNode y = b.path(field);
            boolean xAbsent = x.isMissingNode() || x.isNull();
            boolean yAbsent = y.isMissingNode() || y.isNull();
            if (xAbsent || yAbsent) {
                assertThat(xAbsent && yAbsent).as("field %s", field).isTrue();
            } else if (x.isNumber() && y.isNumber()) {
                assertThat(x.doubleValue()).as("field %s", field).isEqualTo(y.doubleValue());
            } else {
                assertThat(y).as("field %s", field).isEqualTo(x);
            }
        }
    }
}
