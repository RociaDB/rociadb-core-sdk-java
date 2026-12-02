package io.rociadb.sdk;

import com.google.protobuf.Empty;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import rocia.v1.FileServiceGrpc;
import rocia.v1.Rocia.UploadRequest;

/**
 * One {@code Upload} call driven from a blocking thread, with flow control: {@link #send} waits
 * until the transport can take another message. Internal.
 *
 * <p>The server commits an upload only once the client half-closes the stream. Every refusal on
 * the client side therefore goes through {@link #cancel}, never {@link #finish}, which is what
 * keeps the server from committing a stream the client refused.
 */
final class UploadCall {
    private final ClientCall<UploadRequest, Empty> call;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition signal = lock.newCondition();
    // Guarded by lock.
    private Status status;
    private Metadata trailers;

    private UploadCall(ClientCall<UploadRequest, Empty> call) {
        this.call = call;
    }

    static UploadCall start(Channel channel, CallOptions options) {
        UploadCall upload = new UploadCall(channel.newCall(FileServiceGrpc.getUploadMethod(), options));
        upload.call.start(new ClientCall.Listener<>() {
            @Override
            public void onReady() {
                upload.wake();
            }

            @Override
            public void onClose(Status closeStatus, Metadata closeTrailers) {
                upload.lock.lock();
                try {
                    upload.status = closeStatus;
                    upload.trailers = closeTrailers;
                    upload.signal.signalAll();
                } finally {
                    upload.lock.unlock();
                }
            }
        }, new Metadata());
        upload.call.request(1);
        return upload;
    }

    private void wake() {
        lock.lock();
        try {
            signal.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Sends one message once the transport is ready.
     *
     * @return {@code false} when the server already closed the call, so nothing more can be sent
     */
    boolean send(UploadRequest message) throws InterruptedException {
        lock.lock();
        try {
            while (status == null && !call.isReady()) {
                signal.await();
            }
            if (status != null) {
                return false;
            }
        } finally {
            lock.unlock();
        }
        call.sendMessage(message);
        return true;
    }

    /** Whether the server has already closed the call. */
    boolean closed() {
        lock.lock();
        try {
            return status != null;
        } finally {
            lock.unlock();
        }
    }

    /** Half-closes the stream — the client's consent to commit — and waits for the outcome. */
    CallEnd finish() throws InterruptedException {
        if (!closed()) {
            call.halfClose();
        }
        return await();
    }

    /** Abandons the call: the server never commits a cancelled stream. */
    void cancel(String message, Throwable cause) {
        call.cancel(message, cause);
    }

    CallEnd await() throws InterruptedException {
        lock.lock();
        try {
            while (status == null) {
                signal.await();
            }
            return new CallEnd(status, trailers);
        } finally {
            lock.unlock();
        }
    }
}
