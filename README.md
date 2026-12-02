# rociadb-sdk (Java)

Java client SDK for RociaDB's gRPC services: documents, graph, files and
tenants — 23 RPCs behind one typed, asynchronous client.

The SDK is a thin, typed wrapper around the generated gRPC stubs. It handles
connection setup, OAuth2 client-credentials authentication with automatic token
refresh, JSON encoding and decoding of payloads (with Jackson), pagination
bookkeeping and the file-upload wire contract, so callers work with their own
classes and records — or `JsonNode` — instead of hand-building protobuf
messages.

It speaks the gRPC contract of **rocia-db 1.0.0**: the `.proto` in
[`src/main/proto/rocia/v1/`](src/main/proto/rocia/v1/rocia.proto) is a
byte-for-byte copy of the contract published in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks) for that server
release, and [`proto/CONTRACT`](proto/CONTRACT) names the version. An older
server still answers every call; it just leaves out what 1.0.0 added —
document ids on listings, and caller-supplied file dates.

## Guides

The deep dives live in [`docs/`](docs/):
[authentication](docs/authentication.md) ·
[errors and retries](docs/errors-and-retries.md) ·
[documents](docs/documents.md) ·
[graph](docs/graph.md) ·
[files](docs/files.md) ·
[pagination](docs/pagination.md) ·
[tenancy and authorization](docs/tenancy.md) ·
[transport and TLS](docs/transport.md).

## Installation

Java **21** or newer.

```xml
<dependency>
  <groupId>io.github.rociadb</groupId>
  <artifactId>rociadb-sdk</artifactId>
  <version>2.0.1</version>
</dependency>
```

Gradle: `implementation("io.github.rociadb:rociadb-sdk:2.0.1")`.

The runtime dependencies are gRPC Java (with its shaded Netty transport, so no
native library is needed), protobuf-java and Jackson. Nothing else has to be
installed: the build downloads `protoc` and the gRPC plugin itself.

## Quick start

```java
import com.fasterxml.jackson.databind.JsonNode;
import io.rociadb.sdk.*;
import java.nio.charset.StandardCharsets;
import java.util.Map;

try (RociaDbClient client = new RociaDbBuilder()
        .host("http://127.0.0.1:50051")
        .authClientCredentials("https://example.com/token", "client-id", "client-secret")
        .build()
        .join()) {

    // Write a document, and bind a graph node to it in the same call.
    client.putDocument("tenant-1", "products", "sku-123",
            Map.of("sku", "sku-123", "label", "Widget"),
            DocumentWriteOptions.defaults().withNodeBinding(new NodeBinding("product", "catalog")))
        .join();

    // Read it back into any class Jackson can decode, or JsonNode.
    JsonNode product = client.getDocument("tenant-1", "products", "sku-123", JsonNode.class).join();
    System.out.println("product = " + product);

    // Write a second node and relate the two.
    client.putNode("tenant-1", "catalog", "group:grp-1", Map.of("name", "Widgets"),
            WriteOptions.defaults()).join();
    client.addEdge("tenant-1", "catalog", EdgeInput.builder()
            .edgeId("edge-1").from("product:sku-123").to("group:grp-1")
            .label("belongs_to").value(Map.of("weight", 1))
            .build()).join();

    // Upload a file: the SHA-256 digest and the 1 MiB chunking are handled here.
    client.uploadFile("tenant-1", "assets", "manual.txt",
            "hello RociaDB".getBytes(StandardCharsets.UTF_8),
            FileUploadOptions.defaults().withContentType("text/plain")).join();
}
```

`.host(..)` above is a plaintext local address for illustration; see
[transport and TLS](docs/transport.md) for what to use against a real
deployment. The quick start is compiled and run by
`ReadmeExamplesTest`, against the in-process test server.

## Conventions

### Asynchronous by default

Every operation returns a `CompletableFuture` immediately and runs on a virtual
thread, so thousands of concurrent calls cost no platform threads. Compose them
(`thenCompose`, `allOf`), or call `join()` where blocking is fine — on a
virtual thread of your own it costs nothing. **Cancelling a returned future
cancels the gRPC call behind it.**

`RociaDbClient` is thread-safe: build one, share it, and `close()` it once
(it is `AutoCloseable`) to stop the token refresh and release the connection.

### One method per operation

There is exactly one method per server operation. Everything optional travels
in an immutable options value passed last, built from `defaults()` with
`with*` methods that return a copy:

- `WriteOptions` for a write whose only tunable is its idempotency key:
  `deleteDocument`, `putNode`, `deleteEdge`, `deleteFile`.
- `DocumentWriteOptions` for `putDocument`, which can also bind a graph node
  (`withNodeBinding(new NodeBinding(label, graph))`).
- `FileUploadOptions` and `FileStreamUploadOptions` for the two ergonomic
  upload paths.
- `NodeInput` and `EdgeInput` carry one node or edge to write; `EdgeInput`
  also has a builder naming `from` and `to`, so the two cannot be transposed
  silently.

Reads that decode a payload take the target `Class<T>`:
`getDocument(.., Product.class)`, `getNode(.., JsonNode.class)`,
`getEdge(.., Weight.class)`. `tenantId` is the first argument of every
tenant-scoped call, and pagination is positional and last:
`Integer limit` (`null` sends 20), then `String cursor` (`null` for the first
page).

### Idempotency keys

The server deduplicates a write on `(tenant, operation, target, request_id)`.
Left unset, the SDK mints a fresh `"<operation>:<uuid>"` key per call, which
protects against a network replay of one call but not against the caller
issuing the same logical write twice. Supply your own — and reuse it on every
retry — whenever a replay after a timeout must not write twice:

```java
client.putDocument("tenant-1", "products", "sku-123", Map.of("sku", "sku-123"),
        DocumentWriteOptions.defaults().withRequestId("reindex-job-42:sku-123")).join();

client.deleteDocument("tenant-1", "products", "sku-124",
        WriteOptions.defaults().withRequestId("cleanup-7:sku-124")).join();
```

`WriteOptions`' Javadoc is the single place that lists the generated key of
every write. Markers expire after the server's `gc.request_ttl_secs`, 24 hours
by default.

### Pagination

Every paginated read returns `Page<T>` (`items`, `nextCursor`), except the
three document reads that also report a total, which return `DocumentPage<T>`
(`items`, `nextCursor`, `totalCount`, `ids`). **An empty `nextCursor` is the
only end-of-list signal** — a page can legitimately be short or empty
mid-listing:

```java
String cursor = null;
do {
    DocumentPage<JsonNode> page =
            client.listDocuments("tenant-1", "products", JsonNode.class, 100, cursor).join();
    page.items().forEach(System.out::println);
    cursor = page.nextCursor().orElse(null);
} while (cursor != null);
```

See [pagination](docs/pagination.md) for limits, cursor scoping and the cost of
`totalCount`.

### Typed errors

Every failure is a `RociaDbException` (unchecked). Its `kind()` is one closed
set — `STATUS`, `CONFIG`, `CONNECTION`, `AUTH`, `ENCODE`, `DECODE`, `IO`,
`VALIDATION`, `CHECKSUM_MISMATCH`, `SIZE_MISMATCH` — with `code()`, `reason()`
and `status()` accessors plus predicates for the codes worth branching on.
`join()` wraps it in a `CompletionException`; `RociaDbException.unwrap`
strips that:

```java
try {
    JsonNode document = client.getDocument("tenant-1", "products", "sku-123", JsonNode.class).join();
} catch (CompletionException e) {
    RociaDbException error = RociaDbException.unwrap(e).orElseThrow(() -> e);
    if (error.isNotFound()) {
        // "absent" is usually a value in the caller's domain, not a failure.
    } else {
        throw error; // isPermissionDenied(): valid token, missing scope — final.
    }
}
```

The full set is `isUnauthenticated`, `isPermissionDenied`, `isNotFound`,
`isInvalidArgument`, `isAlreadyExists` and `isAborted`. See
[errors and retries](docs/errors-and-retries.md).

### Retrying `ABORTED`

`ABORTED` is the one status the server expects every caller to replay — on
reads as well as writes. `RetryPolicy` and `RociaDbClient.retry` implement that
loop with exponential backoff and full jitter. Build the idempotency key
**once, outside the supplier**, so every attempt carries the same one:

```java
RetryPolicy policy = RetryPolicy.defaults()
        .withMaxAttempts(5)
        .withBaseDelay(Duration.ofMillis(50));
WriteOptions options = WriteOptions.defaults().withRequestId("import-batch-7:node-1");

client.retry(policy, () -> client.putNode("tenant-1", "catalog", "node-1", Map.of("ok", true), options))
        .join();
```

### Authentication happens on its own

`RociaDbBuilder` enables OAuth2 client-credentials auth by default, reading
`AUTH_TOKEN_URL`, `AUTH_CLIENT_ID` and `AUTH_CLIENT_SECRET` from the
environment unless `authClientCredentials` supplies them. `build()` fetches the
first token; from then on a background virtual thread refreshes it before it
expires, and **every unary RPC answered `UNAUTHENTICATED` refreshes the token
and retries itself exactly once**. Seeing that status therefore means the
refreshed credential was rejected too. A streaming call refreshes up front if
its token is nearly expired, and `uploadFile` and the call that opens a download
retry once as well; only `uploadFileChunked` and `uploadFileStream` are left to
retry by hand, since the SDK cannot re-read a stream you handed over. No
`toString()` ever prints a credential or a token. `disableAuth()` turns the
whole mechanism off for a controlled local deployment. See
[authentication](docs/authentication.md).

### Timeouts

`connectTimeout` bounds the dial (10 seconds by default) and `requestTimeout`
puts a deadline on every unary RPC (opt-in, no default). An expired deadline
fails with a `STATUS` error whose code is `DEADLINE_EXCEEDED`. File transfers
are deliberately not covered — use `orTimeout` on the future when one needs a
bound:

```java
RociaDbClient client = new RociaDbBuilder()
        .host("https://rociadb.internal:443")
        .connectTimeout(Duration.ofSeconds(3))
        .requestTimeout(Duration.ofSeconds(10))
        .build()
        .join();
```

## Transport and TLS

RociaDB does not implement TLS itself: the server always listens in
plaintext. In production TLS terminates at a reverse proxy in front of it, the
SDK connects to that proxy with `https://` (typically port 443), and the proxy
forwards plaintext gRPC to the backend. The proxy must be HTTP/2 end to end.

`tlsConfig` replaces the default TLS setup (a private CA, mTLS),
`http2KeepAlive` turns on HTTP/2 keep-alive pings, and `buildWithChannel`
takes an `io.grpc.Channel` you built yourself. Full details in
[transport and TLS](docs/transport.md).

## Logging

The SDK logs through `System.Logger` (logger `io.rociadb.sdk`), which routes to
`java.util.logging` by default and to SLF4J or Log4j when their bridge is on
the classpath. One `DEBUG` line per RPC with its identifying fields; `WARNING`
only for conditions the SDK ran into and carried on past (auth disabled, a
non-`https` token URL, a failed background refresh, …). Nothing it logs ever
contains a token, a client secret, a client id, a token URL or a payload.

## Development

```bash
mvn verify
```

```bash
mvn compile javadoc:javadoc
```

```bash
scripts/check-proto.sh
```

`mise install` (see `mise.toml`) installs the pinned JDK and Maven. `mvn
verify` compiles the contract, then runs the unit tests and the integration
suite against an in-process gRPC server and a mock identity provider under
`src/test/`. See [`AGENTS.md`](AGENTS.md) for the contribution guidelines and
[`CHANGELOG.md`](CHANGELOG.md) when upgrading.

Licensed under Apache-2.0.
