# Files

Files live under a `(tenantId, bucket)` pair and are addressed by `fileId`.
Uploads and downloads are the only streaming RPCs; `statFile`, `listBuckets`,
`listFiles` and `deleteFile` are ordinary unary calls.

## The upload wire contract

What the ergonomic helpers implement for you:

- **Chunks are at most 1 MiB**; a larger one is `INVALID_ARGUMENT`. The SDK
  always sends exactly-1-MiB chunks (the last one possibly shorter), the fewest
  messages for a file, so there is no chunk-size setting.
- **The first message carries the metadata** — `tenant_id`, `bucket`,
  `file_id`, `size_bytes`, `content_type`, `checksum`, `request_id`, and, only
  when restoring a file's dates, `created_at` and `updated_at` — along with the
  first chunk. Later messages are read only for their `chunk`.
- **`checksum` must be exactly 32 raw bytes**, a SHA-256 digest; the SDK refuses
  another length with a `VALIDATION` error before sending anything. **The server
  never verifies that the digest matches the bytes.**
- **The chunks must add up to `size_bytes` exactly**, or the server rejects the
  upload at the end.
- **Re-uploading a `fileId` replaces it**, atomically: a download sees the old
  version or the new one in full, never a mix.
- **An empty file is one message**, metadata only.
- **A file becomes visible only once the whole stream is validated.**

`requestTimeout` does not apply to transfers; bound them with `orTimeout`.

## The three upload tiers

| Method | Input | Does for you | Use when |
| ------ | ----- | ------------ | -------- |
| `uploadFile` | `byte[]` | chunking, the SHA-256, **and** one replay after `UNAUTHENTICATED` | the file fits in memory |
| `uploadFileChunked` | `InputStream` | re-chunking, validates the total against `sizeBytes`, surfaces a failed read as `IO` | the file does not fit in memory but can be hashed ahead of time |
| `uploadFileStream` | `Iterator<rocia.v1.Rocia.UploadRequest>` | nothing at all | you build every protobuf message yourself |

### `uploadFile`

```java
client.uploadFile("tenant-1", "assets", "manual.txt", "hello RociaDB".getBytes(StandardCharsets.UTF_8),
        FileUploadOptions.defaults()
                .withContentType("text/plain")
                .withRequestId("import-42:manual.txt"))
    .join();

FileMetadata metadata = client.statFile("tenant-1", "assets", "manual.txt").join();
System.out.println(metadata.sizeBytes() + " bytes, " + metadata.contentType());
```

The SHA-256 is computed unless `withChecksum` supplies it. The array is not
copied: do not modify it until the future completes. `contentType` defaults to
`application/octet-stream`.

### `uploadFileChunked`

```java
Path path = Path.of("large-report.csv");

// First pass: measure and hash. Both values travel on the first message.
MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
long size;
try (InputStream in = new DigestInputStream(Files.newInputStream(path), sha256)) {
    size = in.transferTo(OutputStream.nullOutputStream());
}

// Second pass: stream it, re-sliced into 1 MiB messages.
try (InputStream in = Files.newInputStream(path)) {
    client.uploadFileChunked("tenant-1", "reports", "large-report.csv", in,
            FileStreamUploadOptions.of(size, sha256.digest()).withContentType("text/csv"))
        .join();
}
```

The stream is read on the call's virtual thread and is not closed by the SDK.
It never holds more than one chunk at a time.

- A read that throws an `IOException` fails the upload with an `IO` error
  (context `"the upload chunk stream"`). **Except** when every declared byte had
  already been read: the SDK reads one byte past `sizeBytes` to catch an
  overlong source, and a source that fails exactly there has delivered a
  complete file, so the upload completes and the failure is logged as a
  warning. A zero `sizeBytes` is never forgiven this way, since publishing an
  empty file would replace whatever is stored.
- A source that produces more or fewer bytes than declared fails with a
  `VALIDATION` error naming the counts.
- In both cases the call is **cancelled**, so the server never commits a stream
  the client refused, and the client-side error is reported ahead of whatever
  the server answered.

### `uploadFileStream`

Zero validation: no re-chunking, no size cap, no checksum, no generated
`request_id`. The messages are the generated `rocia.v1.Rocia.UploadRequest`,
forwarded as they are:

```java
byte[] data = "hello RociaDB".getBytes(StandardCharsets.UTF_8);
Rocia.UploadRequest only = Rocia.UploadRequest.newBuilder()
        .setTenantId("tenant-1").setBucket("assets").setFileId("manual.txt")
        .setSizeBytes(data.length).setContentType("text/plain")
        .setChecksum(ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(data)))
        .setChunk(ByteString.copyFrom(data))
        .setRequestId("import-42:manual.txt")
        .build();
client.uploadFileStream(List.of(only).iterator()).join();
```

An iterator that throws cancels the call and fails it with an `IO` error
(context `"the upload request stream"`). Prefer `uploadFileChunked`.

## The client-side size ceiling

`RociaDbBuilder.maxFileBytes(bytes)` sets the largest file `uploadFile` and
`uploadFileChunked` will send: 5 GiB by default, the default of the server's
`limits.max_file_bytes`. Set it below the server's limit and an oversized upload
fails at once with `VALIDATION`; above, and the server refuses it with
`INVALID_ARGUMENT` once enough has been sent. `uploadFileStream` is unaffected.

## Downloads

```java
byte[] bytes = client.downloadFile("tenant-1", "assets", "manual.txt").join();            // unverified
byte[] verified = client.downloadFileVerified("tenant-1", "assets", "manual.txt").join(); // checked
```

Verified and not buffered — one chunk in memory at a time:

```java
Path part = Path.of("report.csv.part");
try (OutputStream out = Files.newOutputStream(part)) {
    long written = client.downloadFileVerifiedTo("tenant-1", "reports", "report.csv", out).join();
    System.out.println(written + " verified bytes");
} catch (CompletionException e) {
    Files.deleteIfExists(part);   // verification fails at the end: the partial file is yours to remove
    throw e;
}
Files.move(part, Path.of("report.csv"), StandardCopyOption.REPLACE_EXISTING);
```

The raw chunks, unverified — always close the stream:

```java
try (DownloadStream stream = client.downloadFileStream("tenant-1", "assets", "manual.txt").join()) {
    long total = 0;
    while (stream.hasNext()) {
        total += stream.next().length;
    }
}
```

`DownloadStream` is an `Iterator<byte[]>`: `hasNext()` blocks until the next
chunk, and throws a `STATUS` `RociaDbException` if the server ends the stream
with an error. One chunk is received ahead of the one consumed, so a slow
consumer slows the transfer. Closing it early cancels the call.

### What the verified downloads prove

Both call `statFile` first, hash every chunk, and check the byte count against
`sizeBytes` (first: a truncated file fails both checks, and the size is the more
actionable report) then the digest against `checksum`, failing with
`SIZE_MISMATCH` or `CHECKSUM_MISMATCH`. The stream is abandoned as soon as it
overshoots the size.

**But the server never verified the uploader's checksum**, so a match proves the
bytes are the ones the uploader *declared*: it catches storage corruption and
truncation, not an uploader whose digest never matched. `statFile` and the
download are two calls, so a file replaced in between reads as a mismatch.

`downloadFileVerifiedTo` has one more failure, an `IO` error with context
`"writing the downloaded file"` when your stream refuses a chunk or the final
flush fails — and since verification can only fail at the end, **discarding what
was written is your job**: download to a temporary name and rename on success.
`downloadFileVerified` owns its buffer, so it has no such hazard; its buffer is
pre-allocated from the size `statFile` reported, capped at 64 MiB, so an absurd
size cannot make the client reserve gigabytes before a byte has arrived.

## Metadata, listing and deletion

`statFile` returns a `FileMetadata` for the **published** version (an upload in
flight is `NOT_FOUND`):

| Component | Type | What it is |
| --------- | ---- | ---------- |
| `sizeBytes` | `long` (unsigned) | the stored length, checked by the server |
| `contentType` | `String` | the MIME type the uploader declared |
| `checksum` | `byte[]` | the SHA-256 the uploader declared, never verified by the server |
| `createdAt` | `FileTimestamp` | when the file id was first uploaded |
| `updatedAt` | `FileTimestamp` | when it was last uploaded |

### `FileTimestamp`

The dates are strings on the wire, and the contract does not say which format
the server writes. `FileTimestamp` keeps the server's text — `asString()` and
`toString()` always work — and parses it only when asked: `toInstant()`
(nanosecond precision) and `unixNanos()` (a `long`, negative before 1970) parse
**RFC 3339** and fail with a `DECODE` error (context `"file timestamp"`)
otherwise.

Accepted: a `T`, `t` or a space between date and time, an optional fraction of
any length (the first nine digits kept), an offset of `Z`, `z` or `±hh:mm`.
Rejected: a missing offset, any out-of-range field, a leap second (`:60`).
`unixNanos()` also refuses an instant outside the range of a `long` of
nanoseconds (years 1677 to 2262). Compare timestamps as instants, never as
strings.

```java
FileMetadata metadata = client.statFile("tenant-1", "assets", "manual.txt").join();
if (metadata.updatedAt().toInstant().isAfter(metadata.createdAt().toInstant())) {
    System.out.println("this file has been replaced at least once");
}
```

To copy a file with its dates, pass them back as written:

```java
FileUploadOptions options = FileUploadOptions.defaults()
        .withContentType(metadata.contentType())
        .withTimestamps(metadata.createdAt().asString(), metadata.updatedAt().asString());
```

The server refuses dates that are not RFC 3339, one without the other, or a
`createdAt` later than `updatedAt`, with `INVALID_ARGUMENT`.

### Listing and deletion

```java
Page<String> buckets = client.listBuckets("tenant-1", null, null).join();
Page<String> files = client.listFiles("tenant-1", "assets", 100, null).join();
client.deleteFile("tenant-1", "assets", "manual.txt", WriteOptions.defaults()).join();
```

`listBuckets` lists buckets holding at least one file. `deleteFile` is
**idempotent**; an upload in flight is never deleted.
