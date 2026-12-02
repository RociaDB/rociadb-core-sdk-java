package io.rociadb.sdk;

import io.grpc.Channel;
import io.grpc.ChannelCredentials;
import io.grpc.ConnectivityState;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.TlsChannelCredentials;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Configures and builds a {@link RociaDbClient}.
 *
 * <pre>{@code
 * RociaDbClient client = new RociaDbBuilder()
 *         .host("https://rociadb.internal:443")
 *         .authClientCredentials("https://example.com/token", "client-id", "client-secret")
 *         .requestTimeout(Duration.ofSeconds(10))
 *         .build()
 *         .join();
 * }</pre>
 *
 * <p>Every setter returns this builder, and {@link #build()} can be called more than once to
 * build several clients from one configuration. Without {@link #authClientCredentials} the
 * credentials are read from {@code AUTH_TOKEN_URL}, {@code AUTH_CLIENT_ID} and
 * {@code AUTH_CLIENT_SECRET}; {@link #disableAuth()} turns authentication off for a controlled
 * local deployment.
 *
 * <p>{@link #toString()} never prints a credential.
 */
public final class RociaDbBuilder {
    private static final System.Logger LOG = System.getLogger("io.rociadb.sdk");
    static final String DEFAULT_HOST = "http://127.0.0.1:50051";
    static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    static final long DEFAULT_MAX_FILE_BYTES = 5L * 1024 * 1024 * 1024;
    static final String AUTH_TOKEN_URL_ENV = "AUTH_TOKEN_URL";
    static final String AUTH_CLIENT_ID_ENV = "AUTH_CLIENT_ID";
    static final String AUTH_CLIENT_SECRET_ENV = "AUTH_CLIENT_SECRET";

    private String host = DEFAULT_HOST;
    private boolean authEnabled = true;
    private String tokenUrl;
    private String clientId;
    private String clientSecret;
    private Duration connectTimeout;
    private Duration requestTimeout;
    private ChannelCredentials tlsConfig;
    private Duration keepAliveInterval;
    private Duration keepAliveTimeout;
    private Integer maxDecodingMessageSize;
    private Long maxFileBytes;
    // Test seam: where the environment is read from.
    private Function<String, String> environment = System::getenv;

    /** A builder with every setting at its default. */
    public RociaDbBuilder() {}

    /**
     * The server address, a bare {@code scheme://host:port}: {@code http} for plaintext,
     * {@code https} for TLS. Default {@code http://127.0.0.1:50051}. A path, a query string or a
     * fragment is rejected at build time.
     *
     * @param host the address
     * @return this builder
     */
    public RociaDbBuilder host(String host) {
        this.host = Objects.requireNonNull(host, "host");
        return this;
    }

    /**
     * Supplies the OAuth2 client credentials explicitly instead of reading the environment, and
     * enables authentication.
     *
     * @param tokenUrl the token endpoint
     * @param clientId the client id
     * @param clientSecret the client secret
     * @return this builder
     */
    public RociaDbBuilder authClientCredentials(String tokenUrl, String clientId, String clientSecret) {
        this.tokenUrl = Objects.requireNonNull(tokenUrl, "tokenUrl");
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.clientSecret = Objects.requireNonNull(clientSecret, "clientSecret");
        this.authEnabled = true;
        return this;
    }

    /**
     * Turns authentication off: no token is fetched and no {@code authorization} header is sent.
     * For controlled local or test deployments only; the build logs a warning.
     *
     * @return this builder
     */
    public RociaDbBuilder disableAuth() {
        this.authEnabled = false;
        return this;
    }

    /**
     * Bounds the dial, and the connection to the identity provider. Default 10 seconds; zero or
     * negative is rejected at build time.
     *
     * @param timeout the connect timeout
     * @return this builder
     */
    public RociaDbBuilder connectTimeout(Duration timeout) {
        this.connectTimeout = Objects.requireNonNull(timeout, "timeout");
        return this;
    }

    /**
     * Puts a deadline on every unary RPC, per attempt. Opt-in, no default; zero or negative is
     * rejected at build time. File transfers are deliberately not covered. An expired deadline
     * fails with a {@code STATUS} error whose code is {@code DEADLINE_EXCEEDED}.
     *
     * @param timeout the per-attempt deadline
     * @return this builder
     */
    public RociaDbBuilder requestTimeout(Duration timeout) {
        this.requestTimeout = Objects.requireNonNull(timeout, "timeout");
        return this;
    }

    /**
     * Replaces the default TLS setup ({@link TlsChannelCredentials#create()}, the JDK's trust
     * store) for an {@code https} host — a private CA, mTLS, … Ignored on an {@code http} host.
     *
     * @param credentials the channel credentials, typically from {@link TlsChannelCredentials#newBuilder()}
     * @return this builder
     */
    public RociaDbBuilder tlsConfig(ChannelCredentials credentials) {
        this.tlsConfig = Objects.requireNonNull(credentials, "credentials");
        return this;
    }

    /**
     * Sends HTTP/2 keep-alive pings every {@code interval}, also while no call is in flight, and
     * closes the connection when one goes {@code timeout} unanswered. Off by default.
     *
     * @param interval the ping interval
     * @param timeout how long a ping may go unanswered
     * @return this builder
     */
    public RociaDbBuilder http2KeepAlive(Duration interval, Duration timeout) {
        this.keepAliveInterval = Objects.requireNonNull(interval, "interval");
        this.keepAliveTimeout = Objects.requireNonNull(timeout, "timeout");
        return this;
    }

    /**
     * The largest response message the client accepts, in bytes (gRPC's default is 4 MiB). With
     * {@link #buildWithChannel} it is applied per call.
     *
     * @param bytes the limit; zero or negative is rejected at build time
     * @return this builder
     */
    public RociaDbBuilder maxDecodingMessageSize(int bytes) {
        this.maxDecodingMessageSize = bytes;
        return this;
    }

    /**
     * The largest file {@code uploadFile} and {@code uploadFileChunked} will send. Default 5 GiB,
     * the default of the server's own {@code limits.max_file_bytes}, which it only mirrors: the
     * server always has the final say.
     *
     * @param bytes the ceiling; zero or negative is rejected at build time
     * @return this builder
     */
    public RociaDbBuilder maxFileBytes(long bytes) {
        this.maxFileBytes = bytes;
        return this;
    }

    RociaDbBuilder environment(Function<String, String> environment) {
        this.environment = Objects.requireNonNull(environment);
        return this;
    }

    /**
     * Validates the configuration, dials the server, fetches the first token and starts its
     * background refresh.
     *
     * @return the client, or a future failed with a {@code CONFIG}, {@code CONNECTION} or
     *     {@code AUTH} {@link RociaDbException}
     */
    public CompletableFuture<RociaDbClient> build() {
        Settings settings;
        Endpoint endpoint;
        try {
            settings = settings();
            endpoint = parseHost(host);
        } catch (RociaDbException e) {
            return CompletableFuture.failedFuture(e);
        }
        ChannelCredentials credentials = endpoint.tls()
                ? (tlsConfig != null ? tlsConfig : TlsChannelCredentials.create())
                : InsecureChannelCredentials.create();
        ManagedChannel channel;
        try {
            NettyChannelBuilder builder = NettyChannelBuilder.forAddress(endpoint.host(), endpoint.port(), credentials)
                    .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, millisClamped(settings.connectTimeout()));
            if (keepAliveInterval != null) {
                builder.keepAliveTime(keepAliveInterval.toNanos(), TimeUnit.NANOSECONDS)
                        .keepAliveTimeout(keepAliveTimeout.toNanos(), TimeUnit.NANOSECONDS)
                        .keepAliveWithoutCalls(true);
            }
            if (maxDecodingMessageSize != null) {
                builder.maxInboundMessageSize(maxDecodingMessageSize);
            }
            channel = builder.build();
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(RociaDbException.config("the channel configuration was rejected", e));
        }
        return CompletableFuture.supplyAsync(() -> {
            try {
                connect(channel, settings.connectTimeout());
                return finish(channel, true, settings, null);
            } catch (RuntimeException e) {
                channel.shutdownNow();
                throw e;
            }
        }, RociaDbClient.VIRTUAL_THREADS).exceptionallyCompose(RociaDbBuilder::unwrapFailure);
    }

    /**
     * Builds a client on a channel you already have — a custom transport, a load-balanced or
     * in-process channel. Host validation, dialing, {@link #tlsConfig} and
     * {@link #http2KeepAlive} are skipped; authentication, both timeouts,
     * {@link #maxDecodingMessageSize} (applied per call) and {@link #maxFileBytes} still apply.
     * The client never shuts the channel down: it remains yours.
     *
     * @param channel the channel every call is sent on
     * @return the client, or a future failed with a {@code CONFIG} or {@code AUTH}
     *     {@link RociaDbException}
     */
    public CompletableFuture<RociaDbClient> buildWithChannel(Channel channel) {
        Objects.requireNonNull(channel, "channel");
        Settings settings;
        try {
            settings = settings();
        } catch (RociaDbException e) {
            return CompletableFuture.failedFuture(e);
        }
        return CompletableFuture.supplyAsync(
                        () -> finish(channel, false, settings, maxDecodingMessageSize), RociaDbClient.VIRTUAL_THREADS)
                .exceptionallyCompose(RociaDbBuilder::unwrapFailure);
    }

    private static <T> CompletableFuture<T> unwrapFailure(Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        return CompletableFuture.failedFuture(cause);
    }

    private RociaDbClient finish(Channel channel, boolean ownsChannel, Settings settings, Integer perCallMaxInbound) {
        TokenManager tokens = null;
        AutoCloseable refresh = null;
        if (settings.auth() != null) {
            HttpClient http = HttpClient.newBuilder()
                    .connectTimeout(settings.connectTimeout())
                    .build();
            Auth auth = settings.auth();
            try {
                tokens = TokenManager.create(http, auth.tokenUrl(), auth.clientId(), auth.clientSecret()).join();
            } catch (CompletionException e) {
                throw RociaDbException.unwrap(e).orElseGet(() -> RociaDbException.auth("token fetch failed", e));
            }
            refresh = tokens.spawnRefresh(tokens.refreshInterval());
        }
        return new RociaDbClient(
                channel,
                ownsChannel ? (ManagedChannel) channel : null,
                tokens,
                refresh,
                settings.requestTimeout(),
                perCallMaxInbound,
                settings.maxFileBytes(),
                host);
    }

    record Auth(String tokenUrl, String clientId, String clientSecret) {
        @Override
        public String toString() {
            return "Auth[<redacted>]";
        }
    }

    record Settings(Duration connectTimeout, Duration requestTimeout, long maxFileBytes, Auth auth) {}

    Settings settings() {
        Duration connect = connectTimeout == null ? DEFAULT_CONNECT_TIMEOUT : connectTimeout;
        if (connect.isZero() || connect.isNegative()) {
            throw RociaDbException.config("connect_timeout must be greater than zero");
        }
        if (requestTimeout != null && (requestTimeout.isZero() || requestTimeout.isNegative())) {
            throw RociaDbException.config("request_timeout must be greater than zero");
        }
        long fileCeiling = maxFileBytes == null ? DEFAULT_MAX_FILE_BYTES : maxFileBytes;
        if (fileCeiling <= 0) {
            throw RociaDbException.config("max_file_bytes must be greater than zero");
        }
        if (maxDecodingMessageSize != null && maxDecodingMessageSize <= 0) {
            throw RociaDbException.config("max_decoding_message_size must be greater than zero");
        }
        if (keepAliveInterval != null
                && (keepAliveInterval.isZero() || keepAliveInterval.isNegative()
                        || keepAliveTimeout.isZero() || keepAliveTimeout.isNegative())) {
            throw RociaDbException.config("http2_keep_alive interval and timeout must be greater than zero");
        }
        Auth auth = null;
        if (authEnabled) {
            String url = tokenUrl != null ? tokenUrl : required(AUTH_TOKEN_URL_ENV);
            String id = clientId != null ? clientId : required(AUTH_CLIENT_ID_ENV);
            String secret = clientSecret != null ? clientSecret : required(AUTH_CLIENT_SECRET_ENV);
            auth = new Auth(url, id, secret);
        } else {
            LOG.log(System.Logger.Level.WARNING,
                    "RociaDB authentication is disabled; no authorization header will be sent");
        }
        return new Settings(connect, requestTimeout, fileCeiling, auth);
    }

    private String required(String variable) {
        String value = environment.apply(variable);
        if (value == null || value.isEmpty()) {
            throw RociaDbException.config(
                    "missing " + variable + " (set it, or call authClientCredentials, or disableAuth)");
        }
        return value;
    }

    record Endpoint(String host, int port, boolean tls) {}

    static Endpoint parseHost(String host) {
        URI uri;
        try {
            uri = new URI(host);
        } catch (URISyntaxException e) {
            throw RociaDbException.config("host is not a valid URL: " + e.getReason());
        }
        String scheme = uri.getScheme() == null ? null : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw RociaDbException.config("host must start with http:// or https://");
        }
        if (uri.getHost() == null || uri.getHost().isEmpty()) {
            throw RociaDbException.config("host has no host name");
        }
        String path = uri.getRawPath();
        if (path != null && !path.isEmpty() && !path.equals("/")) {
            throw RociaDbException.config("host must not carry a path");
        }
        if (uri.getRawQuery() != null) {
            throw RociaDbException.config("host must not carry a query string");
        }
        if (uri.getRawFragment() != null) {
            throw RociaDbException.config("host must not carry a fragment");
        }
        if (uri.getRawUserInfo() != null) {
            throw RociaDbException.config("host must not carry user info");
        }
        boolean tls = scheme.equals("https");
        int port = uri.getPort() == -1 ? (tls ? 443 : 80) : uri.getPort();
        String name = uri.getHost();
        if (name.startsWith("[") && name.endsWith("]")) {
            name = name.substring(1, name.length() - 1);
        }
        return new Endpoint(name, port, tls);
    }

    private static int millisClamped(Duration duration) {
        long millis = duration.toMillis();
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, millis));
    }

    /** Dials eagerly, so a dead address fails the build rather than the first call. */
    private static void connect(ManagedChannel channel, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        ConnectivityState state = channel.getState(true);
        while (state != ConnectivityState.READY) {
            if (state == ConnectivityState.TRANSIENT_FAILURE) {
                throw RociaDbException.connection("could not connect to the server", null);
            }
            if (state == ConnectivityState.SHUTDOWN) {
                throw RociaDbException.connection("the channel was shut down", null);
            }
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                throw RociaDbException.connection("timed out after " + timeout.toMillis() + " ms", null);
            }
            CountDownLatch latch = new CountDownLatch(1);
            channel.notifyWhenStateChanged(state, latch::countDown);
            try {
                if (!latch.await(left, TimeUnit.NANOSECONDS)) {
                    throw RociaDbException.connection("timed out after " + timeout.toMillis() + " ms", null);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw RociaDbException.connection("interrupted while connecting", e);
            }
            state = channel.getState(false);
        }
    }

    @Override
    public String toString() {
        return "RociaDbBuilder[host=" + host + ", authEnabled=" + authEnabled
                + ", tokenUrl=" + (tokenUrl == null ? "unset" : "set")
                + ", clientId=" + (clientId == null ? "unset" : "set")
                + ", clientSecret=" + (clientSecret == null ? "unset" : "set") + "]";
    }
}
