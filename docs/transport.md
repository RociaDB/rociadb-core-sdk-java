# Transport and TLS

## Where TLS terminates

**RociaDB does not implement TLS itself: the server always listens in
plaintext.** In production TLS terminates at a reverse proxy, the SDK connects
to it with `https://` (typically port 443), and the proxy forwards plaintext
gRPC to the backend. The proxy must be **HTTP/2 end to end**: a downgrade to
HTTP/1.1 makes every call fail, usually with `UNAVAILABLE`.

The transport is chosen from the scheme alone: `https://` uses TLS, `http://`
does not, and a `tlsConfig` is ignored on an `http://` host.

## Host validation

`host(..)` must be a bare `scheme://host:port`. A path (other than a lone `/`),
a query string, a fragment or user info is rejected with a `CONFIG` error
before any connection attempt. The default is `http://127.0.0.1:50051`; without
a port, `http` means 80 and `https` 443.

## Connect timeout

`connectTimeout` bounds the dial; 10 seconds by default. `build()` dials
eagerly and waits for the connection, so a dead address fails the build with a
`CONNECTION` error instead of failing the first call. The same value is the
connect timeout of the OAuth2 HTTP client, whose requests also carry a fixed
30-second timeout.

## Request timeout

`requestTimeout` puts a deadline on every **unary** RPC — opt-in, no default.
It is sent to the server as the call's deadline and enforced locally; an
expired one fails with a `STATUS` error whose code is `DEADLINE_EXCEEDED`.

**It is per attempt**: the refresh-and-retry after `UNAUTHENTICATED`, and each
attempt of `RociaDbClient.retry`, get a fresh deadline.

**File transfers are not covered** — neither the uploads nor the downloads
(the `statFile` inside a verified download is a unary call and is covered). Bound
those with `CompletableFuture.orTimeout`, and cancel the future:

```java
client.downloadFileVerified("tenant-1", "reports", "report.csv")
        .orTimeout(10, TimeUnit.MINUTES)
        .join();
```

## Maximum file size

`maxFileBytes` caps what `uploadFile` and `uploadFileChunked` send; 5 GiB by
default, mirroring the server's own `limits.max_file_bytes`, which always has
the final say.

## Maximum response size

`maxDecodingMessageSize` raises gRPC's 4 MiB default for one response message
— a page of large documents, say. With `buildWithChannel` it is applied per
call.

## Custom TLS

`tlsConfig(ChannelCredentials)` replaces the default
`TlsChannelCredentials.create()`, which trusts the JDK's default trust store:

```java
ChannelCredentials tls = TlsChannelCredentials.newBuilder()
        .trustManager(new File("private-ca.pem"))
        .keyManager(new File("client.pem"), new File("client.key"))   // mTLS
        .build();

RociaDbClient client = new RociaDbBuilder()
        .host("https://rociadb.internal:443")
        .tlsConfig(tls)
        .build()
        .join();
```

**A private CA has to be installed in two places.** `tlsConfig` governs the gRPC
channel only; the OAuth2 client uses the JDK's default trust store
(`javax.net.ssl.trustStore`). Add the CA there too.

## HTTP/2 keep-alive

`http2KeepAlive(interval, timeout)` sends a ping every `interval`, also while no
call is in flight, and closes the connection when one goes `timeout`
unanswered. Off by default. Turn it on through a NAT, a stateful firewall or a
load balancer that drops idle flows; pick an interval comfortably shorter than
their idle timeout. Servers may reject pings they consider too frequent.

## Bringing your own channel

`buildWithChannel(io.grpc.Channel)` skips host validation, dialing, `tlsConfig`
and `http2KeepAlive`: the channel has decided all of that. Authentication, both
timeouts, `maxDecodingMessageSize` and `maxFileBytes` still apply. The client
never shuts that channel down — it remains yours.

```java
ManagedChannel channel = ManagedChannelBuilder.forTarget("dns:///rociadb.internal:50051")
        .defaultLoadBalancingPolicy("round_robin")
        .usePlaintext()
        .build();
RociaDbClient client = new RociaDbBuilder().disableAuth().buildWithChannel(channel).join();
```

## Reusing a builder, and a client

`build()` can be called more than once. `RociaDbClient` is thread-safe and
meant to be shared; `close()` it once.
