package io.rociadb.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * An OAuth2 token, as returned by {@link TokenManager#fetchToken}.
 *
 * <p>Parsing is deliberately tolerant of how real identity providers differ from RFC 6749:
 * {@code expires_in} may be a whole or fractional number (truncated toward zero) or either written
 * as a string, and is assumed to be 300 seconds — with a warning — when absent; {@code token_type}
 * keeps its case and defaults to {@code "Bearer"}; unknown fields are ignored. A present
 * {@code expires_in} that is not a usable non-negative number is an error.
 *
 * <p>{@link #toString()} never prints the token.
 *
 * @param accessToken the bearer token, attached verbatim to the {@code authorization} header
 * @param expiresIn the lifetime in seconds the provider reported, or 300 when it reported none
 * @param tokenType the token type, {@code "Bearer"} when the provider omitted it
 */
public record TokenResponse(String accessToken, long expiresIn, String tokenType) {
    static final long ASSUMED_EXPIRES_IN_SECS = 300;
    private static final String DEFAULT_TOKEN_TYPE = "Bearer";
    private static final System.Logger LOG = System.getLogger("io.rociadb.sdk");

    /**
     * Builds a token response.
     *
     * @param accessToken the token
     * @param expiresIn the lifetime in seconds
     * @param tokenType the token type
     */
    public TokenResponse {
        Objects.requireNonNull(accessToken, "accessToken");
        Objects.requireNonNull(tokenType, "tokenType");
    }

    @Override
    public String toString() {
        return "TokenResponse[accessToken=<redacted>, expiresIn=" + expiresIn + ", tokenType=" + tokenType + "]";
    }

    static TokenResponse parse(byte[] body) {
        JsonNode root;
        try {
            root = Json.tree(body);
        } catch (IOException e) {
            throw RociaDbException.auth("failed to parse token response", new IOException(Json.messageOf(e)));
        }
        if (root == null || !root.isObject()) {
            throw RociaDbException.auth("failed to parse token response: not a JSON object", null);
        }
        JsonNode token = root.get("access_token");
        if (token == null || !token.isTextual()) {
            throw RociaDbException.auth("failed to parse token response: missing access_token", null);
        }
        long expiresIn;
        JsonNode expires = root.get("expires_in");
        if (expires == null || expires.isNull()) {
            LOG.log(System.Logger.Level.WARNING,
                    "token response carried no expires_in; assuming " + ASSUMED_EXPIRES_IN_SECS + " seconds");
            expiresIn = ASSUMED_EXPIRES_IN_SECS;
        } else {
            expiresIn = parseExpiresIn(expires);
        }
        JsonNode type = root.get("token_type");
        String tokenType = type != null && type.isTextual() ? type.asText() : DEFAULT_TOKEN_TYPE;
        return new TokenResponse(token.asText(), expiresIn, tokenType);
    }

    private static long parseExpiresIn(JsonNode expires) {
        BigDecimal value;
        try {
            if (expires.isNumber()) {
                if (expires.isDouble() || expires.isFloat()) {
                    double d = expires.asDouble();
                    if (!Double.isFinite(d)) {
                        throw new NumberFormatException("not finite");
                    }
                    value = BigDecimal.valueOf(d);
                } else {
                    value = expires.decimalValue();
                }
            } else if (expires.isTextual()) {
                String text = expires.asText().trim();
                if (text.equalsIgnoreCase("inf") || text.equalsIgnoreCase("infinity")
                        || text.equalsIgnoreCase("+infinity") || text.equalsIgnoreCase("-infinity")
                        || text.equalsIgnoreCase("nan")) {
                    throw new NumberFormatException("not finite");
                }
                value = new BigDecimal(text);
            } else {
                throw new NumberFormatException("not a number");
            }
        } catch (NumberFormatException e) {
            throw RociaDbException.auth("failed to parse token response: expires_in is not a number", null);
        }
        if (value.signum() < 0) {
            throw RociaDbException.auth("failed to parse token response: expires_in is negative", null);
        }
        try {
            return value.toBigInteger().longValueExact();
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }
}
