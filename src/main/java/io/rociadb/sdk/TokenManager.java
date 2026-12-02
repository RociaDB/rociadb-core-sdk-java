package io.rociadb.sdk;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Holds an OAuth2 client-credentials token and keeps it fresh.
 *
 * <p>{@link RociaDbClient} drives one of these by itself; this class is public for code that needs
 * a token outside the client's lifecycle — to reuse the same credential against another service,
 * for example.
 *
 * <ul>
 *   <li>{@link #fetchToken} is the standalone one-shot fetch underneath everything.</li>
 *   <li>{@link #create} fetches the first token; {@link #interceptor()} stamps the cached
 *       {@code authorization} header on every gRPC call it intercepts.</li>
 *   <li>{@link #spawnRefresh} starts the background refresh: at two thirds of the token's
 *       lifetime (at least five seconds, at most what is left of it), and after a failure with
 *       jittered exponential backoff — about 1, 2, 4, 8, 16, then 30 seconds, each drawn from the
 *       upper half of its ceiling. A still-valid token is never dropped because a refresh
 *       failed.</li>
 *   <li>{@link #refreshNow()} refreshes eagerly; concurrent callers share one in-flight fetch,
 *       its failure included. {@link #requestRefresh()} is the lazy counterpart, which only wakes
 *       the background task. {@link #ensureFresh(Duration)} refreshes only when less than a margin
 *       of the token's lifetime is left.</li>
 * </ul>
 *
 * <p>Nothing here ever logs a token, a client secret, a client id or the token URL.
 */
public final class TokenManager {
    private static final System.Logger LOG = System.getLogger("io.rociadb.sdk");
    static final Duration MIN_REFRESH_INTERVAL = Duration.ofSeconds(5);
    static final Duration REFRESH_RETRY_BASE_DELAY = Duration.ofSeconds(1);
    static final Duration REFRESH_RETRY_MAX_DELAY = Duration.ofSeconds(30);
    static final Duration TOKEN_REQUEST_TIMEOUT = Duration.ofSeconds(30);
    private static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);

    private final HttpClient http;
    private final String tokenUrl;
    private final String clientId;
    private final String clientSecret;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    // Guarded by lock.
    private String header;
    private long fetchedAtNanos;
    private long expiresIn;
    private long generation;
    private boolean wakeRequested;
    private CompletableFuture<Void> inflight;

    private TokenManager(HttpClient http, String tokenUrl, String clientId, String clientSecret, TokenResponse first) {
        this.http = http;
        this.tokenUrl = tokenUrl;
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        install(first);
    }

    /**
     * Fetches one token with the client-credentials grant: a form-encoded POST of
     * {@code grant_type}, {@code client_id} and {@code client_secret} to {@code tokenUrl}.
     *
     * <p>A non-{@code https} token URL is allowed — local development needs it — but logged as a
     * warning, because the credentials and the token cross the wire in cleartext. The request
     * carries a 30-second timeout; give {@code http} a connect timeout of its own.
     *
     * @param http the HTTP client to send the request with
     * @param tokenUrl the token endpoint
     * @param clientId the client id
     * @param clientSecret the client secret
     * @return the token, or a future failed with an {@code AUTH} {@link RociaDbException}
     */
    public static CompletableFuture<TokenResponse> fetchToken(
            HttpClient http, String tokenUrl, String clientId, String clientSecret) {
        Objects.requireNonNull(http, "http");
        Objects.requireNonNull(tokenUrl, "tokenUrl");
        Objects.requireNonNull(clientId, "clientId");
        Objects.requireNonNull(clientSecret, "clientSecret");
        if (!tokenUrl.toLowerCase(Locale.ROOT).startsWith("https://")) {
            LOG.log(System.Logger.Level.WARNING,
                    "fetching an OAuth2 token over a non-https token_url; client credentials and the access token"
                            + " will be sent in cleartext");
        }
        HttpRequest request;
        try {
            String form = "grant_type=client_credentials"
                    + "&client_id=" + URLEncoder.encode(clientId, StandardCharsets.UTF_8)
                    + "&client_secret=" + URLEncoder.encode(clientSecret, StandardCharsets.UTF_8);
            request = HttpRequest.newBuilder(URI.create(tokenUrl))
                    .timeout(TOKEN_REQUEST_TIMEOUT)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(form))
                    .build();
        } catch (IllegalArgumentException e) {
            // The message of a URI error quotes the URL: keep it out.
            return CompletableFuture.failedFuture(RociaDbException.auth("the token URL is not a valid URI", null));
        }
        return http.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray())
                .handle((response, error) -> {
                    if (error != null) {
                        Throwable cause = error instanceof CompletionException && error.getCause() != null
                                ? error.getCause()
                                : error;
                        // Exception messages from the HTTP stack can name the URL: carry only the type.
                        throw RociaDbException.auth(
                                "token request failed",
                                new IOException(cause.getClass().getSimpleName()));
                    }
                    if (response.statusCode() / 100 != 2) {
                        throw RociaDbException.auth(
                                "token endpoint returned error: HTTP " + response.statusCode(), null);
                    }
                    return TokenResponse.parse(response.body());
                });
    }

    /**
     * Fetches a first token and returns a manager holding it. No background refresh runs until
     * {@link #spawnRefresh} starts one.
     *
     * @param http the HTTP client every fetch is sent with
     * @param tokenUrl the token endpoint
     * @param clientId the client id
     * @param clientSecret the client secret
     * @return the manager, or a future failed with an {@code AUTH} {@link RociaDbException}
     */
    public static CompletableFuture<TokenManager> create(
            HttpClient http, String tokenUrl, String clientId, String clientSecret) {
        return fetchToken(http, tokenUrl, clientId, clientSecret)
                .thenApply(first -> new TokenManager(http, tokenUrl, clientId, clientSecret, first));
    }

    private void install(TokenResponse token) {
        lock.lock();
        try {
            header = token.tokenType() + " " + token.accessToken();
            fetchedAtNanos = System.nanoTime();
            expiresIn = token.expiresIn();
            generation++;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    String currentHeader() {
        lock.lock();
        try {
            return header;
        } finally {
            lock.unlock();
        }
    }

    /** What is left of the cached token's advertised lifetime, saturating at zero. */
    Duration remaining() {
        lock.lock();
        try {
            return remainingLocked();
        } finally {
            lock.unlock();
        }
    }

    private Duration remainingLocked() {
        long lifetimeNanos = expiresIn >= Long.MAX_VALUE / 1_000_000_000L
                ? Long.MAX_VALUE
                : TimeUnit.SECONDS.toNanos(expiresIn);
        long elapsed = System.nanoTime() - fetchedAtNanos;
        return Duration.ofNanos(Math.max(0, lifetimeNanos - elapsed));
    }

    /**
     * When the next scheduled refresh is due, counted from now: two thirds of the cached token's
     * advertised lifetime, at least five seconds, and never more than what is left of it.
     *
     * @return the delay until the next refresh
     */
    public Duration refreshInterval() {
        lock.lock();
        try {
            return refreshIntervalLocked();
        } finally {
            lock.unlock();
        }
    }

    private Duration refreshIntervalLocked() {
        Duration twoThirds = expiresIn >= Long.MAX_VALUE / 2 ? Duration.ofSeconds(Long.MAX_VALUE / 3)
                : Duration.ofSeconds(expiresIn * 2 / 3);
        Duration interval = twoThirds.compareTo(MIN_REFRESH_INTERVAL) < 0 ? MIN_REFRESH_INTERVAL : twoThirds;
        Duration elapsed = Duration.ofNanos(System.nanoTime() - fetchedAtNanos);
        Duration due = interval.minus(elapsed);
        Duration remaining = remainingLocked();
        if (due.compareTo(remaining) > 0) {
            due = remaining;
        }
        return due.isNegative() ? Duration.ZERO : due;
    }

    /**
     * A gRPC interceptor that stamps the cached {@code authorization} header
     * ({@code "<token_type> <access_token>"}) on every call, read when the call starts.
     *
     * @return the interceptor
     */
    public ClientInterceptor interceptor() {
        return new ClientInterceptor() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                    MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
                return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
                    @Override
                    public void start(Listener<RespT> responseListener, Metadata headers) {
                        headers.put(AUTHORIZATION, currentHeader());
                        super.start(responseListener, headers);
                    }
                };
            }
        };
    }

    /**
     * Refreshes now, and completes once a fresh token is in hand.
     *
     * <p>Concurrent callers are coalesced into one fetch and all receive its outcome, its failure
     * included, so a fleet of callers recovering at once sends one request rather than one each.
     * A caller arriving after an attempt has settled makes its own.
     *
     * @return a future completed when the new token is installed, or failed with an {@code AUTH}
     *     {@link RociaDbException}
     */
    public CompletableFuture<Void> refreshNow() {
        CompletableFuture<Void> mine;
        lock.lock();
        try {
            if (inflight != null) {
                return inflight.copy();
            }
            mine = new CompletableFuture<>();
            inflight = mine;
        } finally {
            lock.unlock();
        }
        CompletableFuture<TokenResponse> fetch;
        try {
            fetch = fetchToken(http, tokenUrl, clientId, clientSecret);
        } catch (RuntimeException e) {
            fetch = CompletableFuture.failedFuture(e);
        }
        fetch.whenComplete((token, error) -> {
            lock.lock();
            try {
                inflight = null;
                if (token != null) {
                    install(token);
                }
            } finally {
                lock.unlock();
            }
            if (error != null) {
                mine.completeExceptionally(RociaDbException.unwrap(error)
                        .orElseGet(() -> RociaDbException.auth("token refresh failed", error)));
            } else {
                mine.complete(null);
            }
        });
        return mine.copy();
    }

    /**
     * Refreshes only if less than {@code margin} of the cached token's advertised lifetime is
     * left; otherwise completes at once. This is the check the client runs before every
     * streaming call, with a five-second margin.
     *
     * @param margin the lifetime that must be left
     * @return a future completed once the token is fresh enough
     */
    public CompletableFuture<Void> ensureFresh(Duration margin) {
        Objects.requireNonNull(margin, "margin");
        if (remaining().compareTo(margin) >= 0) {
            return CompletableFuture.completedFuture(null);
        }
        return refreshNow();
    }

    /**
     * Marks the cached token stale without blocking: the background refresh task fetches a new
     * one at its next opportunity, even while it is waiting out a retry backoff. Does nothing
     * visible until {@link #spawnRefresh} has started a task.
     */
    public void requestRefresh() {
        lock.lock();
        try {
            wakeRequested = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Starts the background refresh on a virtual thread, first after {@code interval} and then
     * on the schedule each new token's lifetime dictates. Close the returned handle to stop it.
     *
     * @param interval the delay before the first refresh, typically {@link #refreshInterval()}
     * @return a handle whose {@code close()} stops the task
     */
    public AutoCloseable spawnRefresh(Duration interval) {
        Objects.requireNonNull(interval, "interval");
        RefreshTask task = new RefreshTask(interval);
        task.thread = Thread.ofVirtual().name("rociadb-token-refresh").start(task);
        return task;
    }

    static Duration backoff(int consecutiveFailures) {
        int exponent = Math.min(Math.max(consecutiveFailures - 1, 0), 30);
        long ceilingMillis = Math.min(
                REFRESH_RETRY_BASE_DELAY.toMillis() << exponent, REFRESH_RETRY_MAX_DELAY.toMillis());
        long half = ceilingMillis / 2;
        return Duration.ofMillis(half + ThreadLocalRandom.current().nextLong(ceilingMillis - half + 1));
    }

    @Override
    public String toString() {
        return "TokenManager[token=<redacted>]";
    }

    private final class RefreshTask implements Runnable, AutoCloseable {
        private final Duration firstInterval;
        private volatile boolean closed;
        private Thread thread;

        RefreshTask(Duration firstInterval) {
            this.firstInterval = firstInterval;
        }

        @Override
        public void run() {
            Duration wait = firstInterval;
            int failures = 0;
            while (!closed) {
                lock.lock();
                try {
                    long seenGeneration = generation;
                    long deadline = System.nanoTime() + wait.toNanos();
                    boolean refreshedElsewhere = false;
                    while (!closed && !wakeRequested) {
                        if (generation != seenGeneration) {
                            refreshedElsewhere = true;
                            break;
                        }
                        long left = deadline - System.nanoTime();
                        if (left <= 0) {
                            break;
                        }
                        try {
                            changed.awaitNanos(left);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                    if (closed) {
                        return;
                    }
                    if (refreshedElsewhere && !wakeRequested) {
                        // A caller refreshed eagerly: reschedule from that token.
                        failures = 0;
                        wait = refreshIntervalLocked();
                        continue;
                    }
                    wakeRequested = false;
                } finally {
                    lock.unlock();
                }
                try {
                    refreshNow().join();
                    failures = 0;
                    wait = refreshInterval();
                } catch (CompletionException e) {
                    if (closed) {
                        return;
                    }
                    failures++;
                    wait = backoff(failures);
                    String message = RociaDbException.unwrap(e).map(Throwable::getMessage).orElse("unknown error");
                    LOG.log(System.Logger.Level.WARNING,
                            "background token refresh failed (" + failures + " in a row); retrying in "
                                    + wait.toMillis() + " ms: " + message);
                }
            }
        }

        @Override
        public void close() {
            closed = true;
            lock.lock();
            try {
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            if (thread != null) {
                thread.interrupt();
            }
        }
    }
}
