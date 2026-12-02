package io.rociadb.sdk;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * One page of a paginated listing.
 *
 * <p><strong>An empty {@link #nextCursor()} is the only end-of-list signal.</strong> A page can
 * legitimately be short, or even empty, in the middle of a listing; stop only when
 * {@code nextCursor()} is empty. Cursors are opaque and scoped to the exact call that issued
 * them.
 *
 * @param items the page's items, in the server's order (unmodifiable)
 * @param nextCursor the cursor to pass back for the next page, empty at the end of the listing
 * @param <T> the item type
 */
public record Page<T>(List<T> items, Optional<String> nextCursor) {
    /**
     * Builds a page.
     *
     * @param items the items, copied
     * @param nextCursor the next cursor, empty at the end of the listing
     */
    public Page {
        items = List.copyOf(items);
        Objects.requireNonNull(nextCursor, "nextCursor");
    }
}
