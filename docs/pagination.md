# Pagination

Every paginated read takes `Integer limit` and `String cursor` as its last two
arguments, and returns a record:

| Returns | Fields | Methods |
| ------- | ------ | ------- |
| `DocumentPage<T>` | `items`, `nextCursor`, `totalCount`, `ids` | `listDocuments`, `searchDocuments`, `queryDocuments` |
| `Page<T>` | `items`, `nextCursor` | `listCollections`, `listGraphs`, `listNodes`, `neighborsOut`, `neighborsIn`, `neighborNodesOut`, `neighborNodesIn`, `listBuckets`, `listFiles`, `listTenants` |

## The loop

```java
String cursor = null;
long seen = 0;
do {
    Page<String> page = client.listFiles("tenant-1", "assets", 100, cursor).join();
    seen += page.items().size();
    page.items().forEach(System.out::println);
    // The ONLY correct stop condition. Not items().isEmpty(), not size() < limit.
    cursor = page.nextCursor().orElse(null);
} while (cursor != null);
```

## Limits

- **A `limit` of zero or less is rejected client-side**, with a `VALIDATION`
  error (`page limit must be greater than zero`) and no round trip.
- **The server enforces its own ceiling**, `limits.max_page_size`, 200 by
  default but configurable; anything above it is `INVALID_ARGUMENT`. The SDK
  does not duplicate that ceiling.
- **`limit = null` sends 20**, the SDK's own default, not the server's (50).
  The SDK always sends an explicit limit, so the page size never depends on the
  server's configuration.

## `nextCursor` is the only end-of-list signal

A page can legitimately be short, or empty, in the middle of a listing, while
still carrying a cursor. When the total is an exact multiple of `limit`, the
last full page still carries a cursor and the next call returns an empty page
without one.

Cursors are **opaque** and live for one pagination pass. The SDK maps the wire's
empty cursor to an empty `Optional`.

A cursor belongs to the exact call that issued it. A `neighborsOut` cursor is
scoped to `(tenantId, graph, node, label, direction)`, and `neighborsIn` never
accepts it; changing any of those mid-listing is `INVALID_ARGUMENT`. Restart
with `cursor = null`.

## `totalCount`

The number of documents matching the request before pagination, from the same
state of the store as `items`, an unsigned 64-bit value
(`Long.toUnsignedString`). Free on `listDocuments`, an index count on
`searchDocuments`, proportional to the whole candidate set on
`queryDocuments`. `listCollections` reports a free, maintained `count` per
collection.

## Loading every page at once

The SDK does it in exactly two places, `getOutgoingNeighborNodes` and
`getIncomingNeighborNodes`, documented as unbounded for that reason. Everywhere
else the loop is yours.
