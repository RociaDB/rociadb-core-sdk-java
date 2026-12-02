# Changelog

All notable changes to this project are documented here. Versions follow the
policy shared by every RociaDB SDK: `MAJOR.MINOR` is a feature set defined in
[`rociadb-sdks`](https://github.com/RociaDB/rociadb-sdks/blob/main/VERSIONING.md),
`PATCH` carries fixes only.

## 2.0.1 — 2026-12-02

### Fixed

- The Maven coordinates are now `io.github.rociadb:rociadb-sdk`, a namespace
  Maven Central can verify through the RociaDB GitHub organisation. The
  2.0.0 coordinates, `io.rociadb:rociadb-sdk`, were never published to Maven
  Central. Depend on `io.github.rociadb:rociadb-sdk:2.0.1`; the Java package
  stays `io.rociadb.sdk`, so no code changes.

## 2.0.0 — 2026-12-02

The first release of the Java SDK, implementing the 2.0 feature set against the
contract of rocia-db 1.0.0.

### Added

- `RociaDbBuilder` (`host`, `authClientCredentials`, `disableAuth`,
  `connectTimeout`, `requestTimeout`, `tlsConfig`, `http2KeepAlive`,
  `maxDecodingMessageSize`, `maxFileBytes`, `build`, `buildWithChannel`) and
  `RociaDbClient`, an `AutoCloseable`, thread-safe client whose operations
  return `CompletableFuture` and run on virtual threads.
- Documents: `putDocument` (with an optional `NodeBinding`), `getDocument`,
  `deleteDocument`, `listDocuments`, `searchDocuments`, `queryDocuments`,
  `listCollections`.
- Graph: `putNode`, `putNodes`, `getNode`, `addEdge`, `addEdges`, `getEdge`,
  `deleteEdge`, `neighborsOut`, `neighborsIn`, `listGraphs`, `listNodes`, and
  the helpers `neighborNodesOut`, `neighborNodesIn`,
  `getOutgoingNeighborNodes`, `getIncomingNeighborNodes`.
- Files: `uploadFile`, `uploadFileChunked`, `uploadFileStream`,
  `downloadFileStream`, `downloadFile`, `downloadFileVerified`,
  `downloadFileVerifiedTo`, `statFile`, `deleteFile`, `listBuckets`,
  `listFiles`; `FileMetadata` and `FileTimestamp`.
- Tenants: `listTenants`.
- OAuth2 client credentials with background refresh, refresh-and-retry on
  `UNAUTHENTICATED`, `refreshAuthToken`, `invalidateAuthToken`, and the
  standalone `TokenManager` (`fetchToken`, `create`, `spawnRefresh`,
  `refreshNow`, `requestRefresh`, `ensureFresh`, `interceptor`).
- `RetryPolicy` and `RociaDbClient.retry` for `ABORTED` (and optionally
  `UNAVAILABLE`).
- `RociaDbException` with its `Kind` and the predicates `isUnauthenticated`,
  `isPermissionDenied`, `isNotFound`, `isInvalidArgument`, `isAlreadyExists`,
  `isAborted`.
