package io.rociadb.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ParsingTest {
    @Test
    void parsesRfc3339() {
        assertEquals(Instant.parse("2026-09-19T14:03:07Z"), FileTimestamp.of("2026-09-19T14:03:07Z").toInstant());
        assertEquals(Instant.parse("2026-09-19T12:03:07.250Z"),
                FileTimestamp.of("2026-09-19 14:03:07.250+02:00").toInstant());
        assertEquals(Instant.parse("2026-09-19T14:03:07.123456789Z"),
                FileTimestamp.of("2026-09-19t14:03:07.1234567891234z").toInstant());
        assertEquals(-1_000_000_000L, FileTimestamp.of("1969-12-31T23:59:59Z").unixNanos());
        assertEquals(Instant.parse("2024-02-29T00:00:00Z"), FileTimestamp.of("2024-02-29T00:00:00Z").toInstant());
        assertEquals("anything", FileTimestamp.of("anything").toString());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "2026-09-19T14:03:07", "2026-09-19T14:03:60Z", "2026-02-30T00:00:00Z", "2026-13-01T00:00:00Z",
        "2026-09-19T24:00:00Z", "2026-09-19T14:03:07.Z", "2026-09-19X14:03:07Z", "2026-09-19T14:03:07+2:00",
        "2026-09-19T14:03:07+24:00", "2026-09-19T14:03:07Zjunk", "not a date at all!!", "9999-12-31T23:59:59Z"
    })
    void rejectsAnythingElseWithADecodeError(String raw) {
        RociaDbException error = assertThrows(RociaDbException.class, () -> {
            FileTimestamp timestamp = FileTimestamp.of(raw);
            timestamp.toInstant();
            timestamp.unixNanos();
        });
        assertEquals(RociaDbException.Kind.DECODE, error.kind());
        assertEquals("file timestamp", error.context().orElseThrow());
    }

    private static TokenResponse token(String json) {
        return TokenResponse.parse(json.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void tokenResponsesAreParsedTolerantly() {
        assertEquals(new TokenResponse("abc", 3600, "Bearer"),
                token("{\"access_token\":\"abc\",\"expires_in\":3600,\"token_type\":\"Bearer\"}"));
        assertEquals(3600, token("{\"access_token\":\"abc\",\"expires_in\":\"3600\"}").expiresIn());
        assertEquals(3600, token("{\"access_token\":\"abc\",\"expires_in\":3600.9}").expiresIn());
        assertEquals(TokenResponse.ASSUMED_EXPIRES_IN_SECS, token("{\"access_token\":\"abc\"}").expiresIn());
        assertEquals("Bearer", token("{\"access_token\":\"abc\",\"expires_in\":1}").tokenType());
        assertEquals("bearer", token("{\"access_token\":\"abc\",\"token_type\":\"bearer\",\"scope\":\"x\"}").tokenType());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "{\"expires_in\":600}", "{\"access_token\":1}", "{\"access_token\":\"a\",\"expires_in\":-1}",
        "{\"access_token\":\"a\",\"expires_in\":\"soon\"}", "{\"access_token\":\"a\",\"expires_in\":\"Infinity\"}",
        "[]", "not json"
    })
    void unusableTokenResponsesAreAuthErrors(String json) {
        assertEquals(RociaDbException.Kind.AUTH, assertThrows(RociaDbException.class, () -> token(json)).kind());
    }
}
