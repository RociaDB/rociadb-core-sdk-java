package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * One edge to write with {@code addEdge} or {@code addEdges}.
 *
 * <p>{@code from} and {@code to} are named rather than positional for a reason: they are
 * same-typed, and a transposed pair persists the edge in the reverse direction with no error
 * whenever both endpoint nodes exist. Build one with {@link #builder()}. The {@code edgeId} is
 * raw — do not prefix it with the label. Instances are immutable.
 *
 * <p>A {@code (from, label, to)} triplet names at most one edge: adding a second edge over a
 * triplet another edge holds fails with {@code ALREADY_EXISTS}, while reusing the same
 * {@code edgeId} over its own triplet replaces its properties. Both endpoints must already exist,
 * or the write fails with {@code NOT_FOUND}.
 */
public final class EdgeInput {
    private final String edgeId;
    private final String from;
    private final String to;
    private final String label;
    private final Object value;
    private final String requestId;

    private EdgeInput(String edgeId, String from, String to, String label, Object value, String requestId) {
        this.edgeId = Objects.requireNonNull(edgeId, "edgeId");
        this.from = Objects.requireNonNull(from, "from");
        this.to = Objects.requireNonNull(to, "to");
        this.label = Objects.requireNonNull(label, "label");
        this.value = value;
        this.requestId = requestId;
    }

    /**
     * An edge to write.
     *
     * @param edgeId the edge id
     * @param from the node the edge starts from
     * @param to the node the edge points to
     * @param label the relation type
     * @param value the edge's properties, serialized to JSON
     * @return the input
     */
    public static EdgeInput of(String edgeId, String from, String to, String label, Object value) {
        return new EdgeInput(edgeId, from, to, label, value, null);
    }

    /**
     * Sets the idempotency key. Set it on any write that might have to be replayed.
     *
     * @param requestId the key
     * @return a copy carrying the key
     */
    public EdgeInput withRequestId(String requestId) {
        return new EdgeInput(edgeId, from, to, label, value, Objects.requireNonNull(requestId, "requestId"));
    }

    /**
     * A builder naming every field, for call sites where the positional {@link #of} would hide
     * a transposed {@code from} / {@code to}.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /** @return the edge id */
    public String edgeId() {
        return edgeId;
    }

    /** @return the node the edge starts from */
    public String from() {
        return from;
    }

    /** @return the node the edge points to */
    public String to() {
        return to;
    }

    /** @return the relation type */
    public String label() {
        return label;
    }

    /** @return the properties to write, serialized at call time */
    public Object value() {
        return value;
    }

    /** @return the caller-supplied idempotency key, if any */
    public Optional<String> requestId() {
        return Optional.ofNullable(requestId);
    }

    @Override
    public String toString() {
        return "EdgeInput[edgeId=" + edgeId + ", from=" + from + ", to=" + to + ", label=" + label
                + ", requestId=" + requestId + "]";
    }

    /** Builds an {@link EdgeInput} field by field. */
    public static final class Builder {
        private String edgeId;
        private String from;
        private String to;
        private String label;
        private Object value;
        private String requestId;

        private Builder() {}

        /**
         * @param edgeId the edge id
         * @return this builder
         */
        public Builder edgeId(String edgeId) {
            this.edgeId = edgeId;
            return this;
        }

        /**
         * @param from the node the edge starts from
         * @return this builder
         */
        public Builder from(String from) {
            this.from = from;
            return this;
        }

        /**
         * @param to the node the edge points to
         * @return this builder
         */
        public Builder to(String to) {
            this.to = to;
            return this;
        }

        /**
         * @param label the relation type
         * @return this builder
         */
        public Builder label(String label) {
            this.label = label;
            return this;
        }

        /**
         * @param value the edge's properties, serialized to JSON
         * @return this builder
         */
        public Builder value(Object value) {
            this.value = value;
            return this;
        }

        /**
         * @param requestId the idempotency key
         * @return this builder
         */
        public Builder requestId(String requestId) {
            this.requestId = requestId;
            return this;
        }

        /**
         * Builds the input.
         *
         * @return the edge input
         * @throws NullPointerException if the id, an endpoint or the label is missing
         */
        public EdgeInput build() {
            return new EdgeInput(edgeId, from, to, label, value, requestId);
        }
    }
}
