package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * One node to upsert with {@code putNodes}.
 *
 * <p>{@code nodeId} is the <strong>complete</strong> node id ({@code "product:sku-1"}), not a
 * {@code (label, id)} pair for the SDK to reassemble. The value is serialized to JSON and must
 * be a JSON object. Instances are immutable.
 */
public final class NodeInput {
    private final String nodeId;
    private final Object value;
    private final String requestId;

    private NodeInput(String nodeId, Object value, String requestId) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.value = value;
        this.requestId = requestId;
    }

    /**
     * A node to write, with an SDK-generated idempotency key.
     *
     * @param nodeId the complete node id
     * @param value the node's properties, serialized to a JSON object
     * @return the input
     */
    public static NodeInput of(String nodeId, Object value) {
        return new NodeInput(nodeId, value, null);
    }

    /**
     * Sets the idempotency key. Set it on any batch that might have to be replayed.
     *
     * @param requestId the key
     * @return a copy carrying the key
     */
    public NodeInput withRequestId(String requestId) {
        return new NodeInput(nodeId, value, Objects.requireNonNull(requestId, "requestId"));
    }

    /**
     * The complete node id.
     *
     * @return the node id
     */
    public String nodeId() {
        return nodeId;
    }

    /**
     * The properties to write.
     *
     * @return the value, serialized at call time
     */
    public Object value() {
        return value;
    }

    /**
     * The caller-supplied idempotency key, if any.
     *
     * @return the key
     */
    public Optional<String> requestId() {
        return Optional.ofNullable(requestId);
    }

    @Override
    public String toString() {
        // The payload is never printed: the logging policy keeps payloads out of every log.
        return "NodeInput[nodeId=" + nodeId + ", requestId=" + requestId + "]";
    }
}
