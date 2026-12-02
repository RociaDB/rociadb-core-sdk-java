package io.rociadb.sdk;

import java.util.Objects;

/**
 * One neighbor of a node, as listed by {@code neighborsOut} and {@code neighborsIn}: the node
 * reached and the edge that reaches it, nothing else. {@code getEdge} returns an edge's
 * properties; {@code neighborNodesOut} and {@code neighborNodesIn} return the node payloads.
 *
 * @param nodeId the neighboring node
 * @param edgeId the edge that reaches it
 */
public record Neighbor(String nodeId, String edgeId) {
    /**
     * Builds a neighbor.
     *
     * @param nodeId the node id
     * @param edgeId the edge id
     */
    public Neighbor {
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(edgeId, "edgeId");
    }
}
