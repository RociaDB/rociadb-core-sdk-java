package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import rocia.v1.Rocia;

class FilesTest {
    static final int MIB = 1024 * 1024;

    FakeRocia server;
    RociaDbClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = new FakeRocia();
        client = Support.noAuth(server);
    }

    @AfterEach
    void tearDown() {
        client.close();
        server.close();
    }

    private boolean stored(String fileId) {
        return server.files.getOrDefault("t/b", new java.util.TreeMap<>()).containsKey(fileId);
    }

    private static byte[] bytes(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) (i * 31 + 7);
        }
        return data;
    }

    @Test
    void uploadsInOneMebibyteChunksWithAComputedChecksum() {
        byte[] data = bytes(MIB + 10);
        await(client.uploadFile("t", "b", "f", data, FileUploadOptions.defaults().withContentType("text/plain")));
        List<Rocia.UploadRequest> stream = server.uploadStreams.peek();
        assertEquals(2, stream.size());
        assertEquals(MIB, stream.get(0).getChunk().size());
        assertEquals(10, stream.get(1).getChunk().size());
        assertEquals(data.length, stream.get(0).getSizeBytes());
        assertEquals(0, stream.get(1).getSizeBytes());
        assertTrue(stream.get(1).getTenantId().isEmpty());
        assertTrue(stream.get(0).getRequestId().matches("upload_file:[0-9a-f-]{36}"));
        assertArrayEquals(RociaDbClient.sha256(data), stream.get(0).getChecksum().toByteArray());
        assertTrue(stream.get(0).getCreatedAt().isEmpty());

        FileMetadata metadata = await(client.statFile("t", "b", "f"));
        assertEquals(data.length, metadata.sizeBytes());
        assertEquals("text/plain", metadata.contentType());
        assertArrayEquals(await(client.downloadFile("t", "b", "f")), data);
        assertArrayEquals(await(client.downloadFileVerified("t", "b", "f")), data);
    }

    @Test
    void anEmptyFileIsOneMetadataMessage() {
        await(client.uploadFile("t", "b", "empty", new byte[0], FileUploadOptions.defaults()));
        assertEquals(1, server.uploadStreams.peek().size());
        assertEquals(0, await(client.downloadFileVerified("t", "b", "empty")).length);
    }

    @Test
    void timestampsRideOnTheFirstMessage() {
        await(client.uploadFile("t", "b", "f", bytes(3), FileUploadOptions.defaults()
                .withTimestamps("2020-01-01T00:00:00Z", "2021-01-01T00:00:00Z")));
        FileMetadata metadata = await(client.statFile("t", "b", "f"));
        assertEquals("2020-01-01T00:00:00Z", metadata.createdAt().asString());
        assertEquals(1577836800L * 1_000_000_000L, metadata.createdAt().unixNanos());
    }

    @Test
    void theClientSideCeilingAndTheChecksumLengthAreValidated() {
        RociaDbClient small = new RociaDbBuilder().disableAuth().maxFileBytes(4).buildWithChannel(server.channel()).join();
        RociaDbException tooBig = failure(small.uploadFile("t", "b", "f", bytes(5), FileUploadOptions.defaults()));
        assertEquals(RociaDbException.Kind.VALIDATION, tooBig.kind());
        RociaDbException badChecksum = failure(client.uploadFile("t", "b", "f", bytes(5),
                FileUploadOptions.defaults().withChecksum(new byte[31])));
        assertEquals(RociaDbException.Kind.VALIDATION, badChecksum.kind());
        assertTrue(server.uploadStreams.isEmpty());
        small.close();
    }

    @Test
    void chunkedUploadReslicesTheSource() {
        byte[] data = bytes(2 * MIB + 5);
        await(client.uploadFileChunked("t", "b", "big", new ByteArrayInputStream(data),
                FileStreamUploadOptions.of(data.length, RociaDbClient.sha256(data)).withContentType("text/csv")));
        List<Rocia.UploadRequest> stream = server.uploadStreams.peek();
        assertEquals(3, stream.size());
        assertEquals(MIB, stream.get(1).getChunk().size());
        assertEquals(5, stream.get(2).getChunk().size());
        assertArrayEquals(data, await(client.downloadFileVerified("t", "b", "big")));
    }

    @Test
    void aShortSourceIsRefusedAndNeverCommitted() {
        byte[] data = bytes(10);
        RociaDbException error = failure(client.uploadFileChunked("t", "b", "short", new ByteArrayInputStream(data),
                FileStreamUploadOptions.of(20, RociaDbClient.sha256(data))));
        assertEquals(RociaDbException.Kind.VALIDATION, error.kind());
        assertTrue(error.getMessage().contains("fewer"), error.getMessage());
        assertFalse(stored("short"));
    }

    @Test
    void aLongSourceIsRefusedAndNeverCommitted() {
        byte[] data = bytes(MIB + 1);
        RociaDbException error = failure(client.uploadFileChunked("t", "b", "long", new ByteArrayInputStream(data),
                FileStreamUploadOptions.of(MIB, RociaDbClient.sha256(data))));
        assertEquals(RociaDbException.Kind.VALIDATION, error.kind());
        assertTrue(error.getMessage().contains("more than"), error.getMessage());
        assertFalse(stored("long"));
    }

    /** Yields {@code good} bytes, then fails every read. */
    static InputStream failingAfter(byte[] good) {
        return new InputStream() {
            int position;

            @Override
            public int read() throws IOException {
                if (position < good.length) {
                    return good[position++] & 0xff;
                }
                throw new IOException("disk on fire");
            }
        };
    }

    @Test
    void aFailingReadIsAnIoErrorAndNeverCommitted() {
        byte[] data = bytes(10);
        RociaDbException error = failure(client.uploadFileChunked("t", "b", "io", failingAfter(Arrays.copyOf(data, 4)),
                FileStreamUploadOptions.of(10, RociaDbClient.sha256(data))));
        assertEquals(RociaDbException.Kind.IO, error.kind());
        assertEquals("the upload chunk stream", error.context().orElseThrow());
        assertFalse(stored("io"));
    }

    @Test
    void aReadFailingAfterEveryDeclaredByteStillCommits() {
        byte[] data = bytes(10);
        await(client.uploadFileChunked("t", "b", "late", failingAfter(data),
                FileStreamUploadOptions.of(10, RociaDbClient.sha256(data))));
        assertTrue(stored("late"));
    }

    @Test
    void aZeroByteSourceThatFailsIsAlwaysReported() {
        RociaDbException error = failure(client.uploadFileChunked("t", "b", "zero", failingAfter(new byte[0]),
                FileStreamUploadOptions.of(0, RociaDbClient.sha256(new byte[0]))));
        assertEquals(RociaDbException.Kind.IO, error.kind());
        assertFalse(stored("zero"));
    }

    @Test
    void theRawStreamIsForwardedAsIs() {
        byte[] data = "hello RociaDB".getBytes(StandardCharsets.UTF_8);
        Rocia.UploadRequest only = Rocia.UploadRequest.newBuilder()
                .setTenantId("t").setBucket("b").setFileId("raw").setSizeBytes(data.length)
                .setContentType("text/plain").setChecksum(ByteString.copyFrom(RociaDbClient.sha256(data)))
                .setChunk(ByteString.copyFrom(data)).setRequestId("import:raw").build();
        await(client.uploadFileStream(List.of(only).iterator()));
        assertEquals("import:raw", server.uploadStreams.peek().get(0).getRequestId());
        assertArrayEquals(data, await(client.downloadFile("t", "b", "raw")));

        Iterator<Rocia.UploadRequest> failing = new Iterator<>() {
            boolean first = true;

            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public Rocia.UploadRequest next() {
                if (first) {
                    first = false;
                    return only.toBuilder().setFileId("raw2").build();
                }
                throw new IllegalStateException("source broke");
            }
        };
        RociaDbException error = failure(client.uploadFileStream(failing));
        assertEquals(RociaDbException.Kind.IO, error.kind());
        assertFalse(stored("raw2"));
    }

    @Test
    void verifiedDownloadsReportSizeThenChecksumMismatches() {
        byte[] data = bytes(100);
        await(client.uploadFile("t", "b", "f", data, FileUploadOptions.defaults()));
        server.tamperedDownloads.put("f", Arrays.copyOf(data, 50));
        RociaDbException size = failure(client.downloadFileVerified("t", "b", "f"));
        assertEquals(RociaDbException.Kind.SIZE_MISMATCH, size.kind());
        assertEquals(100, size.expectedSize().orElseThrow());
        assertEquals(50, size.actualSize().orElseThrow());

        byte[] corrupted = data.clone();
        corrupted[3] ^= 1;
        server.tamperedDownloads.put("f", corrupted);
        RociaDbException checksum = failure(client.downloadFileVerified("t", "b", "f"));
        assertEquals(RociaDbException.Kind.CHECKSUM_MISMATCH, checksum.kind());
        assertArrayEquals(RociaDbClient.sha256(data), checksum.expectedChecksum().orElseThrow());

        server.tamperedDownloads.put("f", bytes(101));
        assertEquals(RociaDbException.Kind.SIZE_MISMATCH, failure(client.downloadFileVerified("t", "b", "f")).kind());
    }

    @Test
    void verifiedDownloadToAWriter() {
        byte[] data = bytes(MIB * 2 + 3);
        await(client.uploadFile("t", "b", "f", data, FileUploadOptions.defaults()));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(data.length, await(client.downloadFileVerifiedTo("t", "b", "f", out)));
        assertArrayEquals(data, out.toByteArray());

        OutputStream broken = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("full");
            }
        };
        RociaDbException error = failure(client.downloadFileVerifiedTo("t", "b", "f", broken));
        assertEquals(RociaDbException.Kind.IO, error.kind());
        assertEquals("writing the downloaded file", error.context().orElseThrow());
    }

    @Test
    void theRawDownloadStreamYieldsChunks() {
        byte[] data = bytes(MIB + 1);
        await(client.uploadFile("t", "b", "f", data, FileUploadOptions.defaults()));
        List<Integer> sizes = new ArrayList<>();
        try (DownloadStream stream = await(client.downloadFileStream("t", "b", "f"))) {
            stream.forEachRemaining(chunk -> sizes.add(chunk.length));
        }
        assertEquals(List.of(MIB, 1), sizes);
        assertTrue(failure(client.downloadFileStream("t", "b", "missing")).isNotFound());
        assertTrue(failure(client.downloadFile("t", "b", "missing")).isNotFound());
    }

    @Test
    void listsAndDeletesFiles() {
        await(client.uploadFile("t", "b", "f1", bytes(1), FileUploadOptions.defaults()));
        await(client.uploadFile("t", "b", "f2", bytes(1), FileUploadOptions.defaults()));
        assertEquals(List.of("b"), await(client.listBuckets("t", null, null)).items());
        assertEquals(List.of("f1", "f2"), await(client.listFiles("t", "b", null, null)).items());
        await(client.deleteFile("t", "b", "f1", WriteOptions.defaults()));
        await(client.deleteFile("t", "b", "f1", WriteOptions.defaults()));
        assertTrue(server.<Rocia.DeleteRequest>requests("Delete").get(0).getRequestId()
                .matches("delete_file:[0-9a-f-]{36}"));
        assertEquals(List.of("f2"), await(client.listFiles("t", "b", null, null)).items());
    }
}
