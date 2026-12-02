package io.rociadb.sdk;

import java.util.Objects;

/**
 * One graph edge, as returned by {@code getEdge}: the same fields an {@link EdgeInput} carries,
 * in the same orientation, so an edge read back feeds straight into a write.
 *
 * <p>{@code edgeId} is echoed from the argument the read was made with; the server does not
 * repeat it. The properties come back normalized (object keys sorted, whitespace removed): the
 * JSON that was stored, not the bytes originally sent.
 *
 * @param edgeId the edge id, echoed from the request
 * @param from the node the edge starts from
 * @param to the node the edge points to
 * @param label the relation type
 * @param value the edge's own properties, decoded
 * @param <T> the decoded payload type
 */
public record Edge<T>(String edgeId, String from, String to, String label, T value) {
    /**
     * Builds an edge.
     *
     * @param edgeId the edge id
     * @param from the start node
     * @param to the end node
     * @param label the label
     * @param value the decoded properties
     */
    public Edge {
        Objects.requireNonNull(edgeId, "edgeId");
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        Objects.requireNonNull(label, "label");
    }
}
