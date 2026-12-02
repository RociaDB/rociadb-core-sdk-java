package io.rociadb.sdk;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.LinkedBlockingQueue;
import rocia.v1.FileServiceGrpc;
import rocia.v1.Rocia.DownloadRequest;
import rocia.v1.Rocia.DownloadResponse;

/**
 * The chunks of one download, as {@code downloadFileStream} returns them, unverified.
 *
 * <p>Iterate it to receive each chunk as it arrives; {@link #hasNext()} blocks until the next
 * chunk or the end of the stream, and fails with a {@code STATUS} {@link RociaDbException} if
 * the server ends the stream with an error. The client receives one chunk ahead of the one being
 * consumed, so a slow consumer slows the transfer instead of buffering it.
 *
 * <p>Always close it, typically with try-with-resources: closing a stream that has not reached its
 * end cancels the call. Not thread-safe: consume it from one thread at a time.
 */
public final class DownloadStream implements Iterator<byte[]>, AutoCloseable {
    private static final Object HEADERS = new Object();

    private final ClientCall<DownloadRequest, DownloadResponse> call;
    private final LinkedBlockingQueue<Object> events = new LinkedBlockingQueue<>();
    private final String operation;
    private byte[] next;
    private CallEnd end;
    private boolean closed;

    private DownloadStream(ClientCall<DownloadRequest, DownloadResponse> call, String operation) {
        this.call = call;
        this.operation = operation;
    }

    /** Starts the call. Package-private: the client opens streams. */
    static DownloadStream start(Channel channel, CallOptions options, DownloadRequest request, String operation) {
        ClientCall<DownloadRequest, DownloadResponse> call =
                channel.newCall(FileServiceGrpc.getDownloadMethod(), options);
        DownloadStream stream = new DownloadStream(call, operation);
        call.start(new ClientCall.Listener<>() {
            @Override
            public void onHeaders(Metadata headers) {
                stream.events.add(HEADERS);
            }

            @Override
            public void onMessage(DownloadResponse message) {
                stream.events.add(message.getChunk().toByteArray());
            }

            @Override
            public void onClose(Status status, Metadata trailers) {
                stream.events.add(new CallEnd(status, trailers));
            }
        }, new Metadata());
        call.sendMessage(request);
        call.halfClose();
        call.request(1);
        return stream;
    }

    /**
     * Waits until the call has either been accepted (headers or a first chunk arrived) or
     * rejected before any chunk. Returns the rejection, or {@code null} once accepted.
     */
    CallEnd awaitOpen() throws InterruptedException {
        while (true) {
            Object event = events.take();
            if (event == HEADERS) {
                return null;
            }
            if (event instanceof byte[] chunk) {
                next = chunk;
                return null;
            }
            CallEnd finished = (CallEnd) event;
            end = finished;
            return finished.status().isOk() ? null : finished;
        }
    }

    /**
     * Whether another chunk is coming, blocking until that is known.
     *
     * @return {@code true} when {@link #next()} will return a chunk
     * @throws RociaDbException a {@code STATUS} error if the server ended the stream with one
     */
    @Override
    public boolean hasNext() {
        if (next != null) {
            return true;
        }
        if (end != null) {
            return finish();
        }
        if (closed) {
            return false;
        }
        try {
            while (true) {
                Object event = events.take();
                if (event == HEADERS) {
                    continue;
                }
                if (event instanceof byte[] chunk) {
                    next = chunk;
                    return true;
                }
                end = (CallEnd) event;
                return finish();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            call.cancel("interrupted", e);
            throw RociaDbException.status(operation, Status.CANCELLED.withDescription("interrupted"), null);
        }
    }

    private boolean finish() {
        if (!end.status().isOk() && !closed) {
            throw RociaDbException.status(operation, end.status(), end.trailers());
        }
        return false;
    }

    /**
     * The next chunk.
     *
     * @return the chunk's bytes, never empty-handed: a stream that ends returns {@code false} from
     *     {@link #hasNext()} instead
     * @throws NoSuchElementException at the end of the stream
     * @throws RociaDbException a {@code STATUS} error if the server ended the stream with one
     */
    @Override
    public byte[] next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        byte[] chunk = next;
        next = null;
        call.request(1);
        return chunk;
    }

    /** Cancels the call unless the stream has already ended. Idempotent. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (end == null) {
            call.cancel("download stream closed by the caller", null);
        }
    }
}
