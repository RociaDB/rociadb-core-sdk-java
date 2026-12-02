package io.rociadb.sdk;

import java.util.Objects;

/**
 * A graph neighbor together with its decoded node payload.
 *
 * @param edgeId the edge that reaches the node
 * @param nodeId the neighboring node
 * @param value the node's own properties, decoded
 * @param <T> the decoded payload type
 */
public record NeighborNode<T>(String edgeId, String nodeId, T value) {
    /**
     * Builds a neighbor node.
     *
     * @param edgeId the edge id
     * @param nodeId the node id
     * @param value the decoded payload
     */
    public NeighborNode {
        Objects.requireNonNull(edgeId, "edgeId");
        Objects.requireNonNull(nodeId, "nodeId");
    }
}
