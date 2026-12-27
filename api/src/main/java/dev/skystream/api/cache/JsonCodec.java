package dev.skystream.api.cache;

import tools.jackson.databind.json.JsonMapper;

/** JSON text for cached values. Wrapped in a class so the cache code does not depend on Jackson. */
final class JsonCodec {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private JsonCodec() {}

    static String write(Object value) {
        return MAPPER.writeValueAsString(value);
    }

    /** Throws a RuntimeException when the text is not valid JSON for the type. */
    static <T> T read(String json, Class<T> type) {
        return MAPPER.readValue(json, type);
    }
}
