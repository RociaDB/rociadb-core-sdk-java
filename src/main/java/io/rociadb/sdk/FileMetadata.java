package io.rociadb.sdk;

import java.util.HexFormat;
import java.util.Objects;

/**
 * What {@code statFile} reports about the published version of a stored file.
 *
 * @param sizeBytes the stored length, unsigned, which the server checked against the chunks it
 *     received
 * @param contentType the MIME type the uploader declared, never confirmed against the bytes
 * @param checksum the SHA-256 digest the uploader declared, 32 raw bytes, never verified by the
 *     server
 * @param createdAt when this file id was first uploaded
 * @param updatedAt when it was most recently uploaded, equal to {@code createdAt} until replaced
 */
public record FileMetadata(
        long sizeBytes, String contentType, byte[] checksum, FileTimestamp createdAt, FileTimestamp updatedAt) {
    /**
     * Builds the metadata.
     *
     * @param sizeBytes the unsigned size
     * @param contentType the MIME type
     * @param checksum the digest, copied
     * @param createdAt the creation date
     * @param updatedAt the update date
     */
    public FileMetadata {
        Objects.requireNonNull(contentType, "contentType");
        checksum = Objects.requireNonNull(checksum, "checksum").clone();
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
    }

    /**
     * A copy of the declared digest.
     *
     * @return the raw digest bytes
     */
    @Override
    public byte[] checksum() {
        return checksum.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof FileMetadata that
                && sizeBytes == that.sizeBytes
                && contentType.equals(that.contentType)
                && java.util.Arrays.equals(checksum, that.checksum)
                && createdAt.equals(that.createdAt)
                && updatedAt.equals(that.updatedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(sizeBytes, contentType, java.util.Arrays.hashCode(checksum), createdAt, updatedAt);
    }

    @Override
    public String toString() {
        return "FileMetadata[sizeBytes=" + Long.toUnsignedString(sizeBytes) + ", contentType=" + contentType
                + ", checksum=" + HexFormat.of().formatHex(checksum) + ", createdAt=" + createdAt
                + ", updatedAt=" + updatedAt + "]";
    }
}
