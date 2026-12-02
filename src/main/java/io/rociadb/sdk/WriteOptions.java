package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * Options for a write whose only tunable is its idempotency key: {@code deleteDocument},
 * {@code putNode}, {@code deleteEdge} and {@code deleteFile}.
 *
 * <p>The server deduplicates a write on {@code (tenant, operation, target, request_id)}. Left
 * unset, the SDK generates a fresh key per call, which protects against a network replay of
 * one call but not against the caller issuing the same logical write twice. Supply your own —
 * and reuse it on every retry — whenever a replay must not write twice. The generated keys are:
 *
 * <table>
 *   <caption>Generated idempotency keys</caption>
 *   <tr><th>Call</th><th>Key</th></tr>
 *   <tr><td>{@code putDocument}</td><td>{@code put_document:{collection}:<uuid>}</td></tr>
 *   <tr><td>{@code deleteDocument}</td><td>{@code delete_document:{collection}:<uuid>}</td></tr>
 *   <tr><td>{@code putNode}, {@code putNodes}</td><td>{@code put_node:<uuid>}</td></tr>
 *   <tr><td>{@code addEdge}, {@code addEdges}</td><td>{@code add_edge:<uuid>}</td></tr>
 *   <tr><td>{@code deleteEdge}</td><td>{@code delete_edge:<uuid>}</td></tr>
 *   <tr><td>{@code uploadFile}, {@code uploadFileChunked}</td><td>{@code upload_file:<uuid>}</td></tr>
 *   <tr><td>{@code deleteFile}</td><td>{@code delete_file:<uuid>}</td></tr>
 * </table>
 *
 * <p>A document write with a node binding reuses one key for both writes;
 * {@code uploadFileStream} generates none. Markers expire after the server's
 * {@code gc.request_ttl_secs}, 24 hours by default.
 *
 * <p>Instances are immutable; every {@code with*} method returns a new one.
 */
public final class WriteOptions {
    private static final WriteOptions DEFAULTS = new WriteOptions(null);

    private final String requestId;

    private WriteOptions(String requestId) {
        this.requestId = requestId;
    }

    /**
     * Options with every field at its default.
     *
     * @return the default options
     */
    public static WriteOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Sets the idempotency key.
     *
     * @param requestId the key; the server rejects one longer than 256 UTF-8 bytes
     * @return a copy carrying the key
     */
    public WriteOptions withRequestId(String requestId) {
        return new WriteOptions(Objects.requireNonNull(requestId, "requestId"));
    }

    /**
     * The caller-supplied idempotency key, if any.
     *
     * @return the key, or empty for an SDK-generated one
     */
    public Optional<String> requestId() {
        return Optional.ofNullable(requestId);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof WriteOptions that && Objects.equals(requestId, that.requestId);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(requestId);
    }

    @Override
    public String toString() {
        return "WriteOptions[requestId=" + requestId + "]";
    }
}
