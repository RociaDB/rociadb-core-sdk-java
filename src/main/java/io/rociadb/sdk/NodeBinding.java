package io.rociadb.sdk;

import java.util.Objects;

/**
 * A graph node to upsert alongside a document, see {@link DocumentWriteOptions#withNodeBinding}.
 *
 * <p>The node written is {@code "{label}:{documentId}"} in {@code graph}, carrying
 * {@code {"collection": .., "id": ..}} as its properties. {@code label} and {@code graph} travel
 * together because they are same-typed and therefore transposable.
 *
 * @param label the node label, the prefix of the node id
 * @param graph the graph the node is written to
 */
public record NodeBinding(String label, String graph) {
    /**
     * Builds a binding.
     *
     * @param label the node label
     * @param graph the graph
     */
    public NodeBinding {
        Objects.requireNonNull(label, "label");
        Objects.requireNonNull(graph, "graph");
    }
}
