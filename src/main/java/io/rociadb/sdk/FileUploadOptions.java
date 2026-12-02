package io.rociadb.sdk;

import java.util.Objects;
import java.util.Optional;

/**
 * Options for {@code uploadFile}, the in-memory upload.
 *
 * <p>Instances are immutable; every {@code with*} method returns a new one.
 */
public final class FileUploadOptions {
    private static final FileUploadOptions DEFAULTS = new FileUploadOptions(null, null, null, null, null);

    private final String contentType;
    private final byte[] checksum;
    private final String requestId;
    private final String createdAt;
    private final String updatedAt;

    private FileUploadOptions(
            String contentType, byte[] checksum, String requestId, String createdAt, String updatedAt) {
        this.contentType = contentType;
        this.checksum = checksum;
        this.requestId = requestId;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /**
     * Options with every field at its default: {@code application/octet-stream}, a computed
     * SHA-256, a generated key and server-stamped dates.
     *
     * @return the default options
     */
    public static FileUploadOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Sets the MIME type, {@code application/octet-stream} by default. The server records it as
     * given and never inspects the bytes.
     *
     * @param contentType the MIME type
     * @return a copy carrying it
     */
    public FileUploadOptions withContentType(String contentType) {
        return new FileUploadOptions(
                Objects.requireNonNull(contentType, "contentType"), checksum, requestId, createdAt, updatedAt);
    }

    /**
     * Sets the SHA-256 digest to send instead of computing it from the buffer — only when it is
     * already known from elsewhere. It must be exactly 32 bytes; the call fails with a
     * {@link RociaDbException.Kind#VALIDATION} error otherwise. The server never verifies that
     * the digest matches the bytes.
     *
     * @param checksum the raw 32-byte digest, copied
     * @return a copy carrying it
     */
    public FileUploadOptions withChecksum(byte[] checksum) {
        return new FileUploadOptions(
                contentType, Objects.requireNonNull(checksum, "checksum").clone(), requestId, createdAt, updatedAt);
    }

    /**
     * Sets the idempotency key; see {@link WriteOptions}.
     *
     * @param requestId the key
     * @return a copy carrying it
     */
    public FileUploadOptions withRequestId(String requestId) {
        return new FileUploadOptions(
                contentType, checksum, Objects.requireNonNull(requestId, "requestId"), createdAt, updatedAt);
    }

    /**
     * Gives the file back dates it had elsewhere — a restore or a copy between installations.
     * Leave them unset for a new file, and the server stamps the commit time.
     *
     * <p>Both are RFC 3339 strings, typically {@link FileMetadata#createdAt()} and
     * {@link FileMetadata#updatedAt()} of the source passed through {@link FileTimestamp#asString()}.
     * The server refuses the upload with {@code INVALID_ARGUMENT} when either is not RFC 3339 or
     * {@code createdAt} is later than {@code updatedAt}. A server older than rocia-db 1.0.0
     * ignores both.
     *
     * @param createdAt when the file was first uploaded
     * @param updatedAt when it was last uploaded
     * @return a copy carrying both
     */
    public FileUploadOptions withTimestamps(String createdAt, String updatedAt) {
        return new FileUploadOptions(
                contentType,
                checksum,
                requestId,
                Objects.requireNonNull(createdAt, "createdAt"),
                Objects.requireNonNull(updatedAt, "updatedAt"));
    }

    /** @return the MIME type, if set */
    public Optional<String> contentType() {
        return Optional.ofNullable(contentType);
    }

    /** @return a copy of the caller-supplied digest, if set */
    public Optional<byte[]> checksum() {
        return Optional.ofNullable(checksum).map(byte[]::clone);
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

    byte[] checksumOrNull() {
        return checksum;
    }

    @Override
    public String toString() {
        return "FileUploadOptions[contentType=" + contentType + ", checksum=" + (checksum == null ? "computed" : "set")
                + ", requestId=" + requestId + ", createdAt=" + createdAt + ", updatedAt=" + updatedAt + "]";
    }
}
