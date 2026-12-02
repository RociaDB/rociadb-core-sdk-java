package io.rociadb.sdk;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class Support {
    private Support() {}

    static RociaDbClient noAuth(FakeRocia server) {
        return new RociaDbBuilder().disableAuth().buildWithChannel(server.channel()).join();
    }

    static RociaDbClient withAuth(FakeRocia server, FakeIdp idp) {
        return new RociaDbBuilder()
                .authClientCredentials(idp.tokenUrl(), "client-id", "client-secret")
                .buildWithChannel(server.channel())
                .join();
    }

    static <T> T await(CompletableFuture<T> future) {
        try {
            return future.get(30, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            return fail("timed out");
        } catch (Exception e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new CompletionException(cause);
        }
    }

    static RociaDbException failure(CompletableFuture<?> future) {
        try {
            future.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            assertTrue(RociaDbException.unwrap(e.getCause()).isPresent(), () -> "not a RociaDbException: " + e.getCause());
            return RociaDbException.unwrap(e.getCause()).orElseThrow();
        }
        return fail("expected a failure");
    }
}
