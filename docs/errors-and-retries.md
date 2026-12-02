# Errors and retries

Every operation fails with a `RociaDbException`, an unchecked exception. The
futures the client returns complete exceptionally with it; `join()` wraps it in
a `CompletionException` and `get()` in an `ExecutionException`, and
`RociaDbException.unwrap(throwable)` finds it behind either.

## The kinds

| `kind()` | Raised when |
| -------- | ----------- |
| `STATUS` | a gRPC call returned a non-OK status; `status()`, `code()`, `reason()`, `trailers()` and `operation()` describe it |
| `CONFIG` | the client is misconfigured, detected by `RociaDbBuilder` **before** any connection is attempted |
| `CONNECTION` | a dial failure: DNS, a refused connection, a connect timeout, a TLS handshake |
| `AUTH` | obtaining or refreshing the token failed |
| `ENCODE` | a value could not be serialized to JSON before being sent |
| `DECODE` | a value received could not be decoded: a JSON payload (for a page the message names `item <index>`), or — with `context()` `"file timestamp"` — a `FileTimestamp` that is not RFC 3339 |
| `IO` | an I/O handle **you** handed over failed: the `InputStream` of `uploadFileChunked` (`"the upload chunk stream"`), the iterator of `uploadFileStream` (`"the upload request stream"`), or the `OutputStream` of `downloadFileVerifiedTo` (`"writing the downloaded file"`) |
| `VALIDATION` | a client-side rule about one call's arguments was violated before any network call |
| `CHECKSUM_MISMATCH` | a verified download's SHA-256 disagrees with the stored checksum (`expectedChecksum()`, `actualChecksum()`) |
| `SIZE_MISMATCH` | a verified download's byte count disagrees with the stored size (`expectedSize()`, `actualSize()`) |

A `NullPointerException` for a `null` required argument is the one failure that
is not a `RociaDbException`: it is a bug in the calling code.

### `CONFIG` vs `CONNECTION` vs `VALIDATION`

| Failure | Kind |
| ------- | ---- |
| a host URL with a path, query string or fragment, or no `http`/`https` scheme | `CONFIG` |
| missing `AUTH_TOKEN_URL` / `AUTH_CLIENT_ID` / `AUTH_CLIENT_SECRET` | `CONFIG` |
| a zero or negative `connectTimeout`, `requestTimeout`, `maxFileBytes` or `maxDecodingMessageSize` | `CONFIG` |
| a failed dial, a DNS failure, a refused connection | `CONNECTION` |
| a file over `maxFileBytes`, a checksum that is not 32 bytes, a zero page limit, a chunk stream whose length disagrees with the declared size | `VALIDATION` |

## Reading a status

For most errors the server's `reason` is the snake_case name of the code —
`invalid_argument`, `not_found`, `already_exists`, `permission_denied`,
`unauthenticated`, `internal`; `ABORTED` carries `"conflict"`. Three codes need
the `reason` to decide what to do:

| Code | `reason` | What happened | Replay? |
| ---- | -------- | ------------- | ------- |
| `FAILED_PRECONDITION` | `tenant_purging` | the tenant is being erased | **no** |
| `FAILED_PRECONDITION` | `installation_purging`, `installation_purged` | the installation is being decommissioned | **no** |
| `RESOURCE_EXHAUSTED` | `storage_quota_exceeded` | the write would exceed `limits.max_storage_bytes` | **not as is** — free space first |
| `RESOURCE_EXHAUSTED` | `disk_full` | a TiKV store is under its disk reserve | **not as is** |
| `UNAVAILABLE` | `write_timeout` | a TiKV write did not finish in time | **yes**, spaced, same `request_id` |
| `UNAVAILABLE` | `storage_unavailable` | the storage cluster did not answer | **yes**, spaced, same `request_id` |
| `UNAVAILABLE` | `purge_marks_stale` | this node cannot re-read the purge marks | **yes**, spaced |

`DEADLINE_EXCEEDED` from a `requestTimeout` is produced on the client side and
carries no `reason`; neither does an `UNAVAILABLE` the transport raised because
no server could be reached. Prefer `code()` for control flow.

## Predicates

| Predicate | Code | What it means here |
| --------- | ---- | ------------------ |
| `isUnauthenticated()` | `UNAUTHENTICATED` | on every call but `uploadFileChunked` / `uploadFileStream`, a *refreshed* credential was rejected too |
| `isPermissionDenied()` | `PERMISSION_DENIED` | valid token, missing scope: final |
| `isNotFound()` | `NOT_FOUND` | a single-item read of an absent item, or an edge endpoint missing. Listings return an empty page and deletes are idempotent |
| `isInvalidArgument()` | `INVALID_ARGUMENT` | a rule only the server knows; retrying changes nothing |
| `isAlreadyExists()` | `ALREADY_EXISTS` | only `addEdge` / `addEdges`, from the `(from, label, to)` rule |
| `isAborted()` | `ABORTED` | a transient storage conflict the caller is expected to replay |

## `ABORTED`: the code every caller must replay

`ABORTED` reports a transient storage conflict, never a terminal refusal. **It
is not limited to writes**: on the `tikv` backend a held lock or a region error
can surface on any call, reads included. `putDocument` and `deleteDocument`
absorb up to 5 conflicts server-side first; every other call can return it on
the first one.

**"Transient" does not mean "nothing was written."** The idempotency marker is
confirmed after the write commits, so an `ABORTED` can arrive on a write that
landed. Replaying with the same `request_id` is recognized and returns success
without writing again. A concurrent duplicate — a second call sharing a
`request_id` with one still in flight — also gets `ABORTED`, as does every
replay within `gc.request_lease_secs` (300 s by default) of an interrupted one.

## `RetryPolicy` and `RociaDbClient.retry`

```java
RetryPolicy policy = RetryPolicy.defaults()
        .withMaxAttempts(5)
        .withBaseDelay(Duration.ofMillis(50))
        .withMaxDelay(Duration.ofSeconds(1));

// The key is built once, outside the supplier, so every attempt carries it.
EdgeInput edge = EdgeInput.of("edge-1", "product:sku-1", "group:grp-1", "belongs_to", Map.of("weight", 1))
        .withRequestId("import-batch-7:edge-1");

client.retry(policy, () -> client.addEdge("tenant-1", "catalog", edge)).join();
```

**Schedule.** Attempt *n* (zero-based) is followed by a wait drawn uniformly
from `[0, min(baseDelay * 2^n, maxDelay)]` — exponential backoff with full
jitter. With the defaults the ceilings are 100 ms, 200 ms, 400 ms, …, 2 s.

| Field | Setter | Default |
| ----- | ------ | ------- |
| `maxAttempts` | `withMaxAttempts` | 3 (`1` disables retrying, `0` is read as `1`) |
| `baseDelay` | `withBaseDelay` | 100 ms (`Duration.ZERO` retries without sleeping) |
| `maxDelay` | `withMaxDelay` | 2 s (applied last) |
| `retryUnavailable` | `withRetryUnavailable` | `false` |

**What is retried.** `ABORTED` always; `UNAVAILABLE` only with
`withRetryUnavailable(true)` — safe for reads and for writes with a
caller-supplied `request_id`, off by default because a write with a generated
key replayed after `UNAVAILABLE` is a second, distinct write. Nothing else is
ever retried.

`retry` never invents a "retries exhausted" error: the first error the policy
does not retry, and the last one once attempts run out, are returned as they
are.
