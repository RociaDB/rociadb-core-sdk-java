package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * Options for {@code uploadFileChunked}, the streaming upload.
 *
 * <p>{@code sizeBytes} and {@code checksum} are required: the file's metadata travels on the
 * first gRPC message, before a single byte has been read from the caller's stream, so neither
 * can be derived on the fly. Hash the source ahead of time.
 *
 * <p>Instances are immutable; every {@code with*} method returns a new one.
 */
public final class FileStreamUploadOptions {
    private final long sizeBytes;
    private final byte[] checksum;
    private final String contentType;
    private final String requestId;
    private final String createdAt;
    private final String updatedAt;

    private FileStreamUploadOptions(
            long sizeBytes,
            byte[] checksum,
            String contentType,
            String requestId,
            String createdAt,
            String updatedAt) {
        this.sizeBytes = sizeBytes;
        this.checksum = checksum;
        this.contentType = contentType;
        this.requestId = requestId;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /**
     * Options for a stream of exactly {@code sizeBytes} bytes whose SHA-256 is {@code checksum}.
     *
     * @param sizeBytes the exact total the stream will produce
     * @param checksum the raw 32-byte SHA-256 digest of those bytes, copied; another length fails
     *     the call with a {@link RociaDbException.Kind#VALIDATION} error
     * @return the options
     */
    public static FileStreamUploadOptions of(long sizeBytes, byte[] checksum) {
        return new FileStreamUploadOptions(
                sizeBytes, Objects.requireNonNull(checksum, "checksum").clone(), null, null, null, null);
    }

    /**
     * Sets the MIME type, {@code application/octet-stream} by default.
     *
     * @param contentType the MIME type
     * @return a copy carrying it
     */
    public FileStreamUploadOptions withContentType(String contentType) {
        return new FileStreamUploadOptions(
                sizeBytes, checksum, Objects.requireNonNull(contentType, "contentType"), requestId, createdAt, updatedAt);
    }

    /**
     * Sets the idempotency key; see {@link WriteOptions}. Reuse it when re-issuing an upload
     * that failed.
     *
     * @param requestId the key
     * @return a copy carrying it
     */
    public FileStreamUploadOptions withRequestId(String requestId) {
        return new FileStreamUploadOptions(
                sizeBytes, checksum, contentType, Objects.requireNonNull(requestId, "requestId"), createdAt, updatedAt);
    }

    /**
     * Gives the file back dates it had elsewhere; see {@link FileUploadOptions#withTimestamps}.
     *
     * @param createdAt when the file was first uploaded, RFC 3339
     * @param updatedAt when it was last uploaded, RFC 3339
     * @return a copy carrying both
     */
    public FileStreamUploadOptions withTimestamps(String createdAt, String updatedAt) {
        return new FileStreamUploadOptions(
                sizeBytes,
                checksum,
                contentType,
                requestId,
                Objects.requireNonNull(createdAt, "createdAt"),
                Objects.requireNonNull(updatedAt, "updatedAt"));
    }

    /** @return the declared total size, unsigned */
    public long sizeBytes() {
        return sizeBytes;
    }

    /** @return a copy of the declared digest */
    public byte[] checksum() {
        return checksum.clone();
    }

    /** @return the MIME type, if set */
    public Optional<String> contentType() {
        return Optional.ofNullable(contentType);
    }

    /** @return the caller-supplied idempotency key, if set */
    public Optional<String> requestId() {
        return Optional.ofNullable(requestId);
    }

    /** @return the creation date to restore, if set */
    public Optional<String> createdAt() {
        return Optional.ofNullable(createdAt);
    }

    /** @return the update date to restore, if set */
    public Optional<String> updatedAt() {
        return Optional.ofNullable(updatedAt);
    }

    byte[] checksumRaw() {
        return checksum;
    }

    @Override
    public String toString() {
        return "FileStreamUploadOptions[sizeBytes=" + Long.toUnsignedString(sizeBytes) + ", contentType=" + contentType
                + ", requestId=" + requestId + ", createdAt=" + createdAt + ", updatedAt=" + updatedAt + "]";
    }
}
