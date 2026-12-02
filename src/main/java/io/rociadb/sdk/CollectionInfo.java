package io.rociadb.sdk;

import java.util.Objects;

/**
 * One collection, as listed by {@code listCollections}.
 *
 * @param collection the collection name
 * @param count the number of documents it holds, an unsigned 64-bit maintained counter, free to
 *     read regardless of the collection's size
 */
public record CollectionInfo(String collection, long count) {
    /**
     * Builds a collection entry.
     *
     * @param collection the name
     * @param count the unsigned document count
     */
    public CollectionInfo {
        Objects.requireNonNull(collection, "collection");
    }
}
