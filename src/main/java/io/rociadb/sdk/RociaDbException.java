package io.rociadb.sdk;

import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * The one exception every operation of this SDK fails with.
 *
 * <p>Every {@code CompletableFuture} the client returns completes exceptionally
 * with a {@code RociaDbException}; {@code join()} wraps it in a
 * {@link CompletionException} and {@code get()} in an {@link ExecutionException},
 * which {@link #unwrap(Throwable)} strips. Branch on {@link #kind()}, the closed set
 * of causes, or on the predicates for the gRPC codes worth branching on:
 *
 * <pre>{@code
 * try {
 *     JsonNode doc = client.getDocument("tenant-1", "products", "sku-123", JsonNode.class).join();
 * } catch (CompletionException e) {
 *     RociaDbException error = RociaDbException.unwrap(e).orElseThrow(() -> e);
 *     if (error.isNotFound()) {
 *         // absent is usually a value in the caller's domain, not a failure
 *     } else {
 *         throw error;
 *     }
 * }
 * }</pre>
 */
public final class RociaDbException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The closed set of causes. */
    public enum Kind {
        /** A gRPC call returned a non-OK status; {@link #status()} carries it. */
        STATUS,
        /** The client is misconfigured, detected before any connection was attempted. */
        CONFIG,
        /** A dial or transport failure: DNS, a refused connection, a connect timeout, TLS. */
        CONNECTION,
        /** Obtaining or refreshing the OAuth2 token failed. */
        AUTH,
        /** A value could not be serialized to JSON before being sent. */
        ENCODE,
        /** A value received from the server could not be decoded. */
        DECODE,
        /** An I/O handle the caller handed over failed: an upload source or a download target. */
        IO,
        /** A client-side rule about one call's arguments was violated before any network call. */
        VALIDATION,
        /** A verified download's SHA-256 digest disagrees with the stored checksum. */
        CHECKSUM_MISMATCH,
        /** A verified download's byte count disagrees with the stored size. */
        SIZE_MISMATCH
    }

    private static final Metadata.Key<String> REASON_KEY =
            Metadata.Key.of("reason", Metadata.ASCII_STRING_MARSHALLER);

    private final Kind kind;
    private final String operation;
    private final String context;
    private final transient Status status;
    private final transient Metadata trailers;
    private final byte[] expectedChecksum;
    private final byte[] actualChecksum;
    private final Long expectedSize;
    private final Long actualSize;

    private RociaDbException(
            Kind kind,
            String message,
            Throwable cause,
            String operation,
            String context,
            Status status,
            Metadata trailers,
            byte[] expectedChecksum,
            byte[] actualChecksum,
            Long expectedSize,
            Long actualSize) {
        super(message, cause);
        this.kind = kind;
        this.operation = operation;
        this.context = context;
        this.status = status;
        this.trailers = trailers;
        this.expectedChecksum = expectedChecksum;
        this.actualChecksum = actualChecksum;
        this.expectedSize = expectedSize;
        this.actualSize = actualSize;
    }

    // ---- factories (package-private: only the SDK raises these) ----

    static RociaDbException status(String operation, Throwable grpcError) {
        Status status = Status.fromThrowable(grpcError);
        Metadata trailers = Status.trailersFromThrowable(grpcError);
        return status(operation, status, trailers);
    }

    static RociaDbException status(String operation, Status status, Metadata trailers) {
        String description = status.getDescription();
        String message = operation + " failed: " + status.getCode()
                + (description == null || description.isEmpty() ? "" : ": " + description);
        return new RociaDbException(
                Kind.STATUS, message, status.getCause(), operation, null, status, trailers,
                null, null, null, null);
    }

    static RociaDbException config(String message) {
        return config(message, null);
    }

    static RociaDbException config(String message, Throwable cause) {
        return simple(Kind.CONFIG, "invalid configuration: " + message, cause, null);
    }

    static RociaDbException connection(String message, Throwable cause) {
        return simple(Kind.CONNECTION, "connection failed: " + message, cause, null);
    }

    static RociaDbException auth(String message, Throwable cause) {
        return simple(Kind.AUTH, "authentication failed: " + message, cause, null);
    }

    static RociaDbException encode(String context, Throwable cause) {
        return simple(Kind.ENCODE, "could not encode " + context + ": " + messageOf(cause), cause, context);
    }

    static RociaDbException decode(String context, String detail, Throwable cause) {
        return simple(Kind.DECODE, "could not decode " + context + ": " + detail, cause, context);
    }

    static RociaDbException io(String context, Throwable cause) {
        return simple(Kind.IO, "I/O error on " + context + ": " + messageOf(cause), cause, context);
    }

    static RociaDbException validation(String message) {
        return simple(Kind.VALIDATION, message, null, null);
    }

    static RociaDbException checksumMismatch(byte[] expected, byte[] actual) {
        HexFormat hex = HexFormat.of();
        return new RociaDbException(
                Kind.CHECKSUM_MISMATCH,
                "checksum mismatch: expected " + hex.formatHex(expected) + ", got " + hex.formatHex(actual),
                null, null, null, null, null, expected.clone(), actual.clone(), null, null);
    }

    static RociaDbException sizeMismatch(long expected, long actual) {
        return new RociaDbException(
                Kind.SIZE_MISMATCH,
                "size mismatch: expected " + Long.toUnsignedString(expected) + " bytes, got "
                        + Long.toUnsignedString(actual),
                null, null, null, null, null, null, null, expected, actual);
    }

    private static RociaDbException simple(Kind kind, String message, Throwable cause, String context) {
        String full = message;
        if (cause != null && kind != Kind.ENCODE && kind != Kind.IO && cause.getMessage() != null) {
            full = message + ": " + cause.getMessage();
        }
        return new RociaDbException(kind, full, cause, null, context, null, null, null, null, null, null);
    }

    private static String messageOf(Throwable cause) {
        if (cause == null) {
            return "unknown error";
        }
        return cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
    }

    // ---- accessors ----

    /** The cause of this failure. */
    public Kind kind() {
        return kind;
    }

    /**
     * The SDK operation that failed ({@code "get_document"}, {@code "upload_file"}, …), for a
     * {@link Kind#STATUS} error; empty otherwise.
     */
    public Optional<String> operation() {
        return Optional.ofNullable(operation);
    }

    /**
     * What was being encoded, decoded or read: {@code "file timestamp"},
     * {@code "the upload chunk stream"}, {@code "writing the downloaded file"}, …; empty for
     * the kinds that carry none.
     */
    public Optional<String> context() {
        return Optional.ofNullable(context);
    }

    /** The gRPC code of a {@link Kind#STATUS} error; empty for every other kind. */
    public Optional<Status.Code> code() {
        return status == null ? Optional.empty() : Optional.of(status.getCode());
    }

    /** The raw gRPC status of a {@link Kind#STATUS} error; empty for every other kind. */
    public Optional<Status> status() {
        return Optional.ofNullable(status);
    }

    /** The trailing metadata of a {@link Kind#STATUS} error, when the server sent any. */
    public Optional<Metadata> trailers() {
        return Optional.ofNullable(trailers);
    }

    /**
     * The {@code reason} trailing metadata the server attaches to every error it raises
     * ({@code "not_found"}, {@code "tenant_purging"}, {@code "storage_quota_exceeded"}, …).
     * Empty for a status the SDK or the transport produced itself, such as
     * {@code DEADLINE_EXCEEDED} from a request timeout, and for every non-status kind.
     */
    public Optional<String> reason() {
        if (trailers == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(trailers.get(REASON_KEY));
    }

    /** The digest a {@link Kind#CHECKSUM_MISMATCH} expected (raw bytes), when it is one. */
    public Optional<byte[]> expectedChecksum() {
        return Optional.ofNullable(expectedChecksum).map(byte[]::clone);
    }

    /** The digest a {@link Kind#CHECKSUM_MISMATCH} computed (raw bytes), when it is one. */
    public Optional<byte[]> actualChecksum() {
        return Optional.ofNullable(actualChecksum).map(byte[]::clone);
    }

    /** The byte count a {@link Kind#SIZE_MISMATCH} expected, when it is one. */
    public OptionalLong expectedSize() {
        return expectedSize == null ? OptionalLong.empty() : OptionalLong.of(expectedSize);
    }

    /** The byte count a {@link Kind#SIZE_MISMATCH} received, when it is one. */
    public OptionalLong actualSize() {
        return actualSize == null ? OptionalLong.empty() : OptionalLong.of(actualSize);
    }

    // ---- predicates ----

    private boolean hasCode(Status.Code code) {
        return status != null && status.getCode() == code;
    }

    /**
     * {@code UNAUTHENTICATED}. On every call but {@code uploadFileChunked} and
     * {@code uploadFileStream}, the SDK already refreshed the token and retried once, so this
     * means a refreshed credential was rejected too.
     */
    public boolean isUnauthenticated() {
        return hasCode(Status.Code.UNAUTHENTICATED);
    }

    /** {@code PERMISSION_DENIED}: valid token, missing scope. A refresh will not help. */
    public boolean isPermissionDenied() {
        return hasCode(Status.Code.PERMISSION_DENIED);
    }

    /** {@code NOT_FOUND}: a single-item read of an absent item, or an edge endpoint missing. */
    public boolean isNotFound() {
        return hasCode(Status.Code.NOT_FOUND);
    }

    /** {@code INVALID_ARGUMENT}: a rule only the server knows; retrying changes nothing. */
    public boolean isInvalidArgument() {
        return hasCode(Status.Code.INVALID_ARGUMENT);
    }

    /** {@code ALREADY_EXISTS}: in this SDK, only an edge write over a taken (from, label, to). */
    public boolean isAlreadyExists() {
        return hasCode(Status.Code.ALREADY_EXISTS);
    }

    /** {@code ABORTED}: a transient storage conflict every caller is expected to replay. */
    public boolean isAborted() {
        return hasCode(Status.Code.ABORTED);
    }

    /**
     * Finds the {@code RociaDbException} behind a throwable, looking through the
     * {@link CompletionException} and {@link ExecutionException} wrappers a
     * {@code CompletableFuture} adds.
     *
     * @param throwable what {@code join()}, {@code get()} or a completion stage handed over
     * @return the SDK error, or empty if the throwable is not one
     */
    public static Optional<RociaDbException> unwrap(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < 16; depth++) {
            if (current instanceof RociaDbException error) {
                return Optional.of(error);
            }
            if (current instanceof CompletionException || current instanceof ExecutionException) {
                current = current.getCause();
            } else {
                return Optional.empty();
            }
        }
        return Optional.empty();
    }

    static boolean isGrpcStatus(Throwable throwable) {
        return throwable instanceof StatusRuntimeException || throwable instanceof StatusException;
    }

    static Status.Code codeOf(Throwable grpcError) {
        return Status.fromThrowable(Objects.requireNonNull(grpcError)).getCode();
    }
}
