package io.rociadb.sdk;

/** How a {@link DocumentQueryFilter} compares a field with its values. */
public enum DocumentQueryOperator {
    /** The field equals the single value given. */
    EQ,
    /** The field equals one of the values given. */
    IN,
    /**
     * Case-insensitive substring match on the single value given. A term shorter than three
     * characters is not indexable, and a query in which no filter is indexable is refused with
     * {@code INVALID_ARGUMENT}.
     */
    CONTAINS
}
