# Documents

Seven methods: `putDocument`, `getDocument`, `deleteDocument`, `listDocuments`,
`searchDocuments`, `queryDocuments` and `listCollections`. Every one takes
`tenantId` first and `collection` second.

## Writing and reading one document

```java
record Product(String sku, String label) {}

client.putDocument("tenant-1", "products", "sku-123", new Product("sku-123", "Widget"),
        DocumentWriteOptions.defaults()).join();

// Decodes into the class you pass; JsonNode.class works too.
Product stored = client.getDocument("tenant-1", "products", "sku-123", Product.class).join();

client.deleteDocument("tenant-1", "products", "sku-123", WriteOptions.defaults()).join();
```

Payloads go through Jackson: any value it can serialize — a record, a POJO, a
`Map`, a `JsonNode` — and any class it can decode into. Unknown properties are
ignored on decoding, and the Jackson modules on the classpath (such as
`jackson-datatype-jsr310`) are registered automatically.

`putDocument` is a **complete replacement, not a merge**: the value becomes the
document's entire body. Read, change and write back the whole value.

`deleteDocument` is **idempotent**: deleting an absent id succeeds, so a wrong
`collection` or id is not reported. An unknown id on `getDocument` is
`NOT_FOUND`.

## Binding a graph node to a document

```java
client.putDocument("tenant-1", "products", "sku-123", Map.of("sku", "sku-123"),
        DocumentWriteOptions.defaults()
                .withNodeBinding(new NodeBinding("product", "catalog"))
                .withRequestId("reindex-job-42:sku-123"))
        .join();
// The node written is "product:sku-123" in the "catalog" graph,
// with {"collection": "products", "id": "sku-123"} as its properties.
```

**The second write is not atomic with the first.** The document is written
first and the node second; both share one `request_id`, so replaying the whole
call is safe.

## Listing, searching and querying

```java
// Every document in a collection.
DocumentPage<JsonNode> listed = client.listDocuments("tenant-1", "products", JsonNode.class, 50, null).join();
System.out.println(listed.items().size() + " of " + listed.totalCount());

// Exact match on one field; the value must be a JSON scalar.
DocumentPage<JsonNode> matched =
        client.searchDocuments("tenant-1", "products", "sku", "sku-123", JsonNode.class, null, null).join();

// Several filters, combined with AND, plus sorting.
DocumentPage<JsonNode> queried = client.queryDocuments("tenant-1", "products",
        List.of(new DocumentQueryFilter("status", DocumentQueryOperator.EQ, List.of("active")),
                new DocumentQueryFilter("tier", DocumentQueryOperator.IN, List.of("gold", "silver"))),
        List.of(new DocumentQuerySort("label", DocumentQuerySortDirection.ASC)),
        JsonNode.class, 50, null).join();
```

`EQ` and `CONTAINS` take one value, `IN` the set to match. `CONTAINS` is a
case-insensitive substring match whose terms under 3 characters are not
indexable; a query with no indexable filter is `INVALID_ARGUMENT`. Results are
tie-broken by document id.

### Which document is which: `ids`

`ids().get(i)` is the id `items().get(i)` is stored under — the only way to
learn it for a document whose body does not repeat it. A server older than
rocia-db 1.0.0 does not send ids, and the list is then empty.

```java
DocumentPage<JsonNode> page = client.listDocuments("tenant-1", "products", JsonNode.class, null, null).join();
for (int i = 0; i < page.ids().size(); i++) {
    System.out.println(page.ids().get(i) + ": " + page.items().get(i));
}
```

### What `totalCount` costs

| Method | Cost |
| ------ | ---- |
| `listDocuments` | **free** — a maintained per-collection counter |
| `searchDocuments` | a count over the matching index entries |
| `queryDocuments` | **expensive** — the whole candidate set, on every call |

## Listing collections

```java
Page<CollectionInfo> collections = client.listCollections("tenant-1", 50, null).join();
for (CollectionInfo info : collections.items()) {
    System.out.println(info.collection() + " holds " + info.count() + " documents");
}
```

Only collections holding at least one document are listed.

## Server-side rules

| Rule | Detail |
| ---- | ------ |
| Identifier length | every identifier (`tenantId`, `collection`, `id`, `field`, `graph`, `nodeId`, `edgeId`, `from`, `to`, `label`, `bucket`, `fileId`, `request_id`) is rejected beyond **256 UTF-8 bytes** with `INVALID_ARGUMENT` |
| Payload size | a document, node or edge payload over `limits.max_doc_bytes` (**2 MiB** by default) is `INVALID_ARGUMENT` |
| Search value | must serialize to a JSON scalar |
| Page limits | zero or less is refused client-side; the server's ceiling (200 by default) is its own |
