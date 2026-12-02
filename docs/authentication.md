# Authentication

`rociadb-sdk` authenticates with the OAuth2 **client-credentials** grant.
`RociaDbBuilder` has it enabled by default: `build()` fetches the first token,
installs an interceptor that stamps an `authorization` header on every outgoing
call, and starts a background virtual thread that keeps the token fresh until
the client is closed.

Four things then happen on their own: scheduled refresh, fast recovery from a
failed refresh, refresh-and-retry on `UNAUTHENTICATED`, and a pre-flight refresh
before a streaming call.

## Configuring credentials

```java
RociaDbClient client = new RociaDbBuilder()
        .host("https://rociadb.internal:443")
        .authClientCredentials("https://example.com/token", "client-id", "client-secret")
        .build()
        .join();
```

Without `authClientCredentials`, `build()` reads three environment variables,
and fails with a `CONFIG` error naming the missing one if any is absent:

| Variable | Meaning |
| -------- | ------- |
| `AUTH_TOKEN_URL` | OAuth2 token endpoint |
| `AUTH_CLIENT_ID` | client identifier |
| `AUTH_CLIENT_SECRET` | client secret |

For a controlled local or test deployment, `disableAuth()` turns the whole
mechanism off; the build logs a warning when it does. A token URL that is not
`https://` is allowed — local development needs it — but logged as a warning,
because the credentials and the token cross the wire in cleartext.

The token request is a form-encoded `POST` of `grant_type=client_credentials`,
`client_id` and `client_secret`. It is sent with `java.net.http.HttpClient`,
using `connectTimeout` for the connection and a fixed 30-second request
timeout, so an identity provider that accepts the connection and never answers
cannot hang `build()` or a refresh. It trusts the JDK's default trust store.

## Secrets

Java has no zeroizable string type, so the credentials are plain strings held in
private fields. What the SDK guarantees is that **nothing prints them**: the
`toString()` of `RociaDbBuilder` reports only whether each credential is set,
`RociaDbClient`'s reports the host and whether auth is enabled, and
`TokenResponse`'s redacts the token. Error messages from a failed token fetch
carry the HTTP status or the exception type, never the URL.

## Token lifetime and scheduled refresh

The identity provider (`rocia-idp`) issues tokens that live for **600
seconds**. The background task refreshes at `max(expires_in * 2 / 3, 5s)`,
clamped so it never exceeds the token's remaining lifetime: roughly every 400
seconds. `expires_in` is re-read on every refresh.

## Recovering from a failed refresh

A failed refresh is not left to the next regular tick. Consecutive failures back
off exponentially with jitter — roughly 1 s, 2 s, 4 s, 8 s, 16 s, then 30 s —
each delay drawn from the **upper half** of its ceiling, so a fleet of clients
does not synchronise against the IdP. The first success resets the count. Every
failure is logged once as a warning. A still-valid token is never discarded
because a refresh failed.

## Refresh-and-retry on `UNAUTHENTICATED`

Every **unary** RPC goes through one private helper. When auth is enabled and
the first attempt comes back `UNAUTHENTICATED`, it triggers one coalesced
refresh and re-issues the call exactly once.

- Never more than once: a second `UNAUTHENTICATED` against a fresh token is a
  credential or scope problem that looping cannot fix.
- If the refresh itself fails, the **original** `UNAUTHENTICATED` is returned
  and the refresh failure is logged as a warning.
- `requestTimeout` is per attempt, so a retried call can take up to twice as
  long.

## What the streaming calls get

| Call | Pre-flight refresh | Replay after `UNAUTHENTICATED` |
| ---- | ------------------ | ------------------------------ |
| `uploadFile` | yes | **yes** — same buffer, same `request_id` |
| `uploadFileChunked` | yes | no |
| `uploadFileStream` | yes | no |
| `downloadFileStream` / `downloadFile` / `downloadFileVerified` / `downloadFileVerifiedTo` | yes | **yes** — on the call that opens the stream |

**The pre-flight refresh** runs when less than **five seconds** of the token's
advertised lifetime is left. A server validates the token once, when it accepts
the call, so a transfer that outlives its token keeps running. A pre-flight
refresh that fails is a warning, not an error: the call goes ahead with the
cached token.

**The replay.** `uploadFile` owns its buffer, so it re-sends it once with the
**same** `request_id`, which the server deduplicates. A download is replayable
because a server that rejects it does so before any chunk exists.

`uploadFileChunked` and `uploadFileStream` read a source that belongs to you, and
cannot re-read it. Recover by hand:

```java
FileStreamUploadOptions options = FileStreamUploadOptions.of(sizeBytes, checksum)
        .withRequestId("import-42:large-report.csv");
try (InputStream in = Files.newInputStream(path)) {
    client.uploadFileChunked("tenant-1", "reports", "large-report.csv", in, options).join();
} catch (CompletionException e) {
    RociaDbException error = RociaDbException.unwrap(e).orElseThrow(() -> e);
    if (!error.isUnauthenticated()) {
        throw error;
    }
    client.refreshAuthToken().join();
    try (InputStream in = Files.newInputStream(path)) {   // a fresh stream, the same request_id
        client.uploadFileChunked("tenant-1", "reports", "large-report.csv", in, options).join();
    }
}
```

## `refreshAuthToken` vs `invalidateAuthToken`

Both are no-ops with `disableAuth()`.

`refreshAuthToken()` is **eager**: its future completes once a fresh token is
in hand, or fails with the fetch error. Concurrent callers are coalesced into
one in-flight fetch — **including when it fails**: every caller of that attempt
receives its error rather than repeating the request. A caller arriving after an
attempt has settled makes its own.

`invalidateAuthToken()` is **lazy**: it returns immediately and only wakes the
background task, which fetches at its next opportunity — even while it is
waiting out a retry backoff.

## `UNAUTHENTICATED` vs `PERMISSION_DENIED`

- **`UNAUTHENTICATED`** — the token is missing, expired, malformed or from
  another issuer: the renewal signal, which every call but `uploadFileChunked`
  and `uploadFileStream` already acts on.
- **`PERMISSION_DENIED`** — the token is valid but lacks the scope. A refresh
  will not help. It happens in two cases: a read-only client calling one of the
  7 write RPCs, or an admin-scoped token calling any of the 23 RPCs. See
  [tenancy and authorization](tenancy.md).

## Driving authentication yourself

`TokenManager` is public, for code that needs a token outside the client's
lifecycle:

```java
HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
TokenManager manager = TokenManager.create(http, "https://example.com/token", "client-id", "client-secret").join();

try (AutoCloseable refresh = manager.spawnRefresh(manager.refreshInterval())) {
    ClientInterceptor interceptor = manager.interceptor();   // stamps the cached header
    manager.requestRefresh();                                 // lazy
    manager.ensureFresh(Duration.ofSeconds(5)).join();        // refresh only near expiry
    manager.refreshNow().join();                              // eager
}
```

`TokenManager.fetchToken(http, tokenUrl, clientId, clientSecret)` is the
standalone one-shot fetch underneath, returning a `TokenResponse`
(`accessToken`, `expiresIn`, `tokenType`).

## What the SDK accepts from an identity provider

| Field | Accepted | Missing |
| ----- | -------- | ------- |
| `access_token` | a JSON string | required — absence is an error |
| `expires_in` | a JSON number, whole or fractional (truncated toward zero), **or** either written as a string | assumes 300 seconds and logs a warning |
| `token_type` | any JSON string, case preserved | assumes `"Bearer"` |

Unknown fields are ignored. A *present* `expires_in` that is not a usable
non-negative finite number is an error.
