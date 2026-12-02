# Graph

Nodes and edges live under a `(tenantId, graph)` pair. A graph exists as soon as
its first node is written and disappears with its last one.

## Nodes

```java
client.putNode("tenant-1", "catalog", "product:sku-1", Map.of("sku", "sku-1"), WriteOptions.defaults()).join();

JsonNode node = client.getNode("tenant-1", "catalog", "product:sku-1", JsonNode.class).join();

// A batch, at most 10 calls in flight, one idempotency key per item.
client.putNodes("tenant-1", "catalog", List.of(
        NodeInput.of("product:sku-2", Map.of("sku", "sku-2")),
        NodeInput.of("product:sku-3", Map.of("sku", "sku-3")).withRequestId("import-42:sku-3")))
    .join();
```

`nodeId` is the **complete** id (`"product:sku-1"`); `label:id` is a convention
the server does not enforce. A node write replaces the properties outright, and
the payload must be a JSON **object**. An unknown id on `getNode` is
`NOT_FOUND`.

## Edges

```java
record Belongs(int weight) {}

client.addEdge("tenant-1", "catalog", EdgeInput.builder()
        .edgeId("edge-1").from("product:sku-1").to("group:grp-1").label("belongs_to")
        .value(new Belongs(1))
        .build()).join();

// Edge<T> carries exactly what EdgeInput does, so it feeds straight back into a write.
Edge<Belongs> edge = client.getEdge("tenant-1", "catalog", "edge-1", Belongs.class).join();
client.addEdge("tenant-1", "catalog", EdgeInput.of(edge.edgeId(), edge.from(), edge.to(), edge.label(),
        new Belongs(edge.value().weight() + 1))).join();

client.deleteEdge("tenant-1", "catalog", "edge-1", WriteOptions.defaults()).join();
```

`from` and `to` are same-typed, and a transposed pair persists the edge
reversed with no error, which is what `EdgeInput.builder()` guards against.
The `edgeId` is raw — do not prefix it with the label.

`getEdge` is the only read that returns an edge's properties; they come back
normalized (keys sorted, whitespace removed). `edgeId` is echoed from the
argument. `deleteEdge` is **idempotent**.

- **Endpoints must exist**: `addEdge` and `addEdges` fail with `NOT_FOUND`
  otherwise.
- **A `(from, label, to)` triplet names at most one edge**: a second edge over
  a taken triplet is `ALREADY_EXISTS` (`isAlreadyExists()`); reusing the same
  `edgeId` over its own triplet replaces its properties; a known `edgeId` may
  change endpoints or label.

## Batches

`putNodes` and `addEdges` issue at most **10 calls in flight**. Items sharing an
id are dispatched strictly one after another, in order, so the last one wins;
duplicates are not merged.

**Neither batch is atomic, and each stops at the first error**, cancelling the
calls in flight; the error does not say which items had succeeded. Replay the
same sequence with the same `request_id` values to resume. An item without one
gets a fresh key, which a replay cannot deduplicate.

## Neighbors

```java
Page<Neighbor> page = client.neighborsOut("tenant-1", "catalog", "product:sku-1", "belongs_to", 50, null).join();
for (Neighbor neighbor : page.items()) {
    System.out.println("edge " + neighbor.edgeId() + " -> node " + neighbor.nodeId());
}
```

A cursor is scoped to `(tenantId, graph, node, label, direction)`;
`neighborsIn` never accepts one from `neighborsOut`.

### Neighbors with their node payloads

`neighborNodesOut` / `neighborNodesIn` take the same arguments plus the target
class, and return `Page<NeighborNode<T>>`: one neighbors call for the page, then
one `GetNode` per neighbor on it (at most 10 in flight, order kept). The work is
bounded by `limit`.

```java
String cursor = null;
do {
    Page<NeighborNode<JsonNode>> page = client.neighborNodesOut(
            "tenant-1", "catalog", "product:sku-1", "belongs_to", JsonNode.class, 50, cursor).join();
    for (NeighborNode<JsonNode> neighbor : page.items()) {
        System.out.println(neighbor.nodeId() + " via " + neighbor.edgeId() + " = " + neighbor.value());
    }
    cursor = page.nextCursor().orElse(null);
} while (cursor != null);
```

`getOutgoingNeighborNodes` / `getIncomingNeighborNodes` walk **every** page (50
per page) and return a `List<NeighborNode<T>>`: **unbounded by design**, so use
them only when the degree is known to be small. They stop when the cursor is
absent or repeats any cursor already used in the pass.

Either shape fails the whole page with `NOT_FOUND` if a neighbor's node is
deleted between the two calls.

## Listing graphs and nodes

```java
Page<String> graphs = client.listGraphs("tenant-1", null, null).join();
Page<String> nodes = client.listNodes("tenant-1", "catalog", 100, null).join();
```

`listNodes` against an unknown graph returns an empty page, never an error.
