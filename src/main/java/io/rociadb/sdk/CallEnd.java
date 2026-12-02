package io.rociadb.sdk;

import io.grpc.Metadata;
import io.grpc.Status;

/** How a streaming call ended: its status and trailers. Internal. */
record CallEnd(Status status, Metadata trailers) {
    RociaDbException toError(String operation) {
        return RociaDbException.status(operation, status, trailers);
    }

    boolean isUnauthenticated() {
        return status.getCode() == Status.Code.UNAUTHENTICATED;
    }
}
