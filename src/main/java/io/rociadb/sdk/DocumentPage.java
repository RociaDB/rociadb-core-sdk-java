package io.rociadb.sdk;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One page of documents, from {@code listDocuments}, {@code searchDocuments} or
 * {@code queryDocuments}.
 *
 * <p>Pagination follows the rules of {@link Page}: an empty {@link #nextCursor()} is the only
 * end-of-list signal.
 *
 * @param items the decoded documents, in the server's order (unmodifiable)
 * @param nextCursor the cursor for the next page, empty at the end of the listing
 * @param totalCount the number of documents matching the request before pagination, taken from
 *     the same state of the store as {@code items}; an unsigned 64-bit value (see
 *     {@link Long#toUnsignedString(long)}). Free on {@code listDocuments}, an index count on
 *     {@code searchDocuments}, and proportional to the whole candidate set on
 *     {@code queryDocuments}
 * @param ids {@code ids.get(i)} is the id {@code items.get(i)} is stored under. Empty when the
 *     server predates rocia-db 1.0.0; from 1.0.0 on it always has the length of {@code items}
 * @param <T> the decoded document type
 */
public record DocumentPage<T>(List<T> items, Optional<String> nextCursor, long totalCount, List<String> ids) {
    /**
     * Builds a page.
     *
     * @param items the documents, copied
     * @param nextCursor the next cursor
     * @param totalCount the unsigned total count
     * @param ids the document ids, copied
     */
    public DocumentPage {
        items = List.copyOf(items);
        Objects.requireNonNull(nextCursor, "nextCursor");
        ids = List.copyOf(ids);
    }
}
