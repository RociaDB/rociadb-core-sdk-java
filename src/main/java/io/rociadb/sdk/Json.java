package io.rociadb.sdk;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import java.io.IOException;

/** The JSON codec every payload goes through. Internal. */
final class Json {
    static final ObjectMapper MAPPER = new ObjectMapper()
            .findAndRegisterModules()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private Json() {}

    static ByteString encode(String context, Object value) {
        try {
            return ByteString.copyFrom(MAPPER.writeValueAsBytes(value));
        } catch (IOException | RuntimeException e) {
            throw RociaDbException.encode(context, e);
        }
    }

    static <T> T decode(String context, ByteString json, Class<T> type) {
        try {
            return MAPPER.readValue(json.toByteArray(), type);
        } catch (IOException | RuntimeException e) {
            throw RociaDbException.decode(context, messageOf(e), e);
        }
    }

    static ObjectNode object() {
        return MAPPER.createObjectNode();
    }

    static JsonNode tree(byte[] json) throws IOException {
        return MAPPER.readTree(json);
    }

    static String messageOf(Throwable e) {
        String message = e.getMessage();
        if (message == null) {
            return e.getClass().getSimpleName();
        }
        // Jackson appends a "(through reference chain …)" and source location; keep the first line.
        int newline = message.indexOf('\n');
        return newline < 0 ? message : message.substring(0, newline);
    }
}
