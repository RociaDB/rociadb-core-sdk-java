package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import rocia.v1.Rocia;

class ResilienceTest {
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

    @Test
    void retryReplaysAbortedWithTheSameKey() {
        server.fail("PutNode", Status.ABORTED, 2);
        WriteOptions options = WriteOptions.defaults().withRequestId("import-7:n1");
        RetryPolicy policy = RetryPolicy.defaults().withBaseDelay(Duration.ofMillis(1));
        await(client.retry(policy, () -> client.putNode("t", "g", "n1", Map.of(), options)));
        assertEquals(3, server.calls("PutNode").size());
        assertTrue(server.<Rocia.PutNodeRequest>requests("PutNode").stream()
                .allMatch(r -> r.getRequestId().equals("import-7:n1")));
    }

    @Test
    void retryReturnsTheLastErrorOnceAttemptsRunOut() {
        server.fail("GetDoc", Status.ABORTED, 10);
        RociaDbException error = failure(client.retry(RetryPolicy.defaults().withBaseDelay(Duration.ZERO),
                () -> client.getDocument("t", "c", "a", JsonNode.class)));
        assertTrue(error.isAborted());
        assertEquals(3, server.calls("GetDoc").size());
    }

    @Test
    void retryNeverReplaysOtherCodes() {
        server.fail("GetDoc", Status.UNAVAILABLE, 1);
        RociaDbException error = failure(client.retry(RetryPolicy.defaults(),
                () -> client.getDocument("t", "c", "a", JsonNode.class)));
        assertEquals(Status.Code.UNAVAILABLE, error.code().orElseThrow());
        assertEquals(1, server.calls("GetDoc").size());

        server.fail("ListTenants", Status.UNAVAILABLE, 1);
        await(client.retry(RetryPolicy.defaults().withRetryUnavailable(true).withBaseDelay(Duration.ZERO),
                () -> client.listTenants(null, null)));
        assertEquals(2, server.calls("ListTenants").size());

        server.fail("ListTenants", Status.INVALID_ARGUMENT, 1);
        assertTrue(failure(client.retry(RetryPolicy.defaults().withRetryUnavailable(true),
                () -> client.listTenants(null, null))).isInvalidArgument());
        assertEquals(3, server.calls("ListTenants").size());
    }

    @Test
    void fullJitterStaysUnderTheCeiling() {
        RetryPolicy policy = RetryPolicy.defaults();
        for (int i = 0; i < 500; i++) {
            assertTrue(policy.delayAfter(0).compareTo(Duration.ofMillis(100)) <= 0);
            assertTrue(policy.delayAfter(10).compareTo(Duration.ofSeconds(2)) <= 0);
        }
        assertEquals(Duration.ZERO, policy.withBaseDelay(Duration.ZERO).delayAfter(3));
        assertEquals(1, policy.withMaxAttempts(0).effectiveMaxAttempts());
    }

    @Test
    void requestTimeoutIsADeadlineExceeded() {
        server.delay("ListTenants", Duration.ofMillis(500));
        RociaDbClient timed = new RociaDbBuilder().disableAuth().requestTimeout(Duration.ofMillis(50))
                .buildWithChannel(server.channel()).join();
        RociaDbException error = failure(timed.listTenants(null, null));
        assertEquals(Status.Code.DEADLINE_EXCEEDED, error.code().orElseThrow());
        assertTrue(error.reason().isEmpty());
        timed.close();
    }

    @Test
    void cancellingTheFutureCancelsTheCall() throws Exception {
        server.delay("ListTenants", Duration.ofSeconds(2));
        CompletableFuture<Page<String>> future = client.listTenants(null, null);
        Thread.sleep(100);
        long start = System.nanoTime();
        future.cancel(true);
        assertTrue(future.isCancelled());
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 1000);
    }
}
