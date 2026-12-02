package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * Options for {@code putDocument}: its idempotency key, and an optional graph node to bind to
 * the document in the same call.
 *
 * <p>Instances are immutable; every {@code with*} method returns a new one. See
 * {@link WriteOptions} for how idempotency keys work.
 */
public final class DocumentWriteOptions {
    private static final DocumentWriteOptions DEFAULTS = new DocumentWriteOptions(null, null);

    private final String requestId;
    private final NodeBinding nodeBinding;

    private DocumentWriteOptions(String requestId, NodeBinding nodeBinding) {
        this.requestId = requestId;
        this.nodeBinding = nodeBinding;
    }

    /**
     * Options with every field at its default: a generated key and no node binding.
     *
     * @return the default options
     */
    public static DocumentWriteOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Sets the idempotency key, shared by the document write and the node write.
     *
     * @param requestId the key
     * @return a copy carrying the key
     */
    public DocumentWriteOptions withRequestId(String requestId) {
        return new DocumentWriteOptions(Objects.requireNonNull(requestId, "requestId"), nodeBinding);
    }

    /**
     * Also upserts the graph node {@code "{label}:{documentId}"} in the binding's graph.
     *
     * <p><strong>The second write is not atomic with the first.</strong> The document is written
     * first and the node second, so a failed node write leaves the document in place without its
     * binding. Both writes share one idempotency key, which makes replaying the whole call safe.
     *
     * @param nodeBinding the node to bind
     * @return a copy carrying the binding
     */
    public DocumentWriteOptions withNodeBinding(NodeBinding nodeBinding) {
        return new DocumentWriteOptions(requestId, Objects.requireNonNull(nodeBinding, "nodeBinding"));
    }

    /**
     * The caller-supplied idempotency key, if any.
     *
     * @return the key, or empty for an SDK-generated one
     */
    public Optional<String> requestId() {
        return Optional.ofNullable(requestId);
    }

    /**
     * The node binding, if any.
     *
     * @return the binding
     */
    public Optional<NodeBinding> nodeBinding() {
        return Optional.ofNullable(nodeBinding);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof DocumentWriteOptions that
                && Objects.equals(requestId, that.requestId)
                && Objects.equals(nodeBinding, that.nodeBinding);
    }

    @Override
    public int hashCode() {
        return Objects.hash(requestId, nodeBinding);
    }

    @Override
    public String toString() {
        return "DocumentWriteOptions[requestId=" + requestId + ", nodeBinding=" + nodeBinding + "]";
    }
}
