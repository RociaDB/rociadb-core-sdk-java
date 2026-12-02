package io.rociadb.sdk;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * One filter of a {@code queryDocuments} call. Filters combine with logical AND.
 *
 * <p>How many values an operator expects is the server's contract: {@code EQ} and
 * {@code CONTAINS} take one, {@code IN} takes the set to match. Each value is serialized to
 * JSON with the client's codec.
 *
 * @param field the document field to filter on
 * @param operator the comparison
 * @param values the values, each serialized to JSON (unmodifiable; may hold {@code null}, which
 *     is JSON {@code null})
 */
public record DocumentQueryFilter(String field, DocumentQueryOperator operator, List<Object> values) {
    /**
     * Builds a filter.
     *
     * @param field the field
     * @param operator the operator
     * @param values the values, copied
     */
    public DocumentQueryFilter {
        Objects.requireNonNull(field, "field");
        Objects.requireNonNull(operator, "operator");
        values = Collections.unmodifiableList(new ArrayList<>(Objects.requireNonNull(values, "values")));
    }
}
