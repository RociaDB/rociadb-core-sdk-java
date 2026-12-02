package io.rociadb.sdk;

import java.util.Objects;

/**
 * One sort key of a {@code queryDocuments} call. Results are always tie-broken by document id,
 * so the ordering is total and stable across pages.
 *
 * @param field the document field to sort on
 * @param direction the direction
 */
public record DocumentQuerySort(String field, DocumentQuerySortDirection direction) {
    /**
     * Builds a sort key.
     *
     * @param field the field
     * @param direction the direction
     */
    public DocumentQuerySort {
        Objects.requireNonNull(field, "field");
        Objects.requireNonNull(direction, "direction");
    }
}
