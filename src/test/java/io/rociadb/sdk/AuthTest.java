package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.grpc.Status;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AuthTest {
    FakeRocia server;
    FakeIdp idp;

    @BeforeEach
    void setUp() throws Exception {
        server = new FakeRocia();
        idp = new FakeIdp();
    }

    @AfterEach
    void tearDown() {
        server.close();
        idp.close();
    }

    @Test
    void buildFetchesATokenAndStampsEveryCall() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            await(client.listTenants(null, null));
            assertEquals("Bearer token-1", server.calls("ListTenants").get(0).authorization());
            Map<String, String> form = idp.forms.peek();
            assertEquals("client_credentials", form.get("grant_type"));
            assertEquals("client-id", form.get("client_id"));
            assertEquals("client-secret", form.get("client_secret"));
            assertFalse(client.toString().contains("secret"));
            assertFalse(client.toString().contains("token-1"));
        }
    }

    @Test
    void disabledAuthSendsNoHeader() {
        try (RociaDbClient client = Support.noAuth(server)) {
            await(client.listTenants(null, null));
            assertNull(server.calls("ListTenants").get(0).authorization());
            await(client.refreshAuthToken());
            client.invalidateAuthToken();
        }
    }

    @Test
    void credentialsComeFromTheEnvironment() {
        Map<String, String> env = Map.of("AUTH_TOKEN_URL", idp.tokenUrl(), "AUTH_CLIENT_ID", "env-id",
                "AUTH_CLIENT_SECRET", "env-secret");
        try (RociaDbClient client =
                new RociaDbBuilder().environment(env::get).buildWithChannel(server.channel()).join()) {
            assertEquals("env-id", idp.forms.peek().get("client_id"));
        }
        RociaDbException missing = failure(new RociaDbBuilder()
                .environment(Map.of("AUTH_TOKEN_URL", "x", "AUTH_CLIENT_ID", "y")::get)
                .buildWithChannel(server.channel()));
        assertEquals(RociaDbException.Kind.CONFIG, missing.kind());
        assertTrue(missing.getMessage().contains("AUTH_CLIENT_SECRET"));
    }

    @Test
    void aFailingIdpFailsTheBuildWithAnAuthError() {
        idp.responder = n -> new FakeIdp.Response(401, "{\"error\":\"invalid_client\"}");
        RociaDbException error = failure(new RociaDbBuilder()
                .authClientCredentials(idp.tokenUrl(), "id", "secret").buildWithChannel(server.channel()));
        assertEquals(RociaDbException.Kind.AUTH, error.kind());
        assertFalse(error.getMessage().contains(idp.tokenUrl()));
        assertFalse(error.getMessage().contains("secret"));
    }

    @Test
    void unauthenticatedRefreshesAndRetriesOnce() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            server.acceptedHeaders = Set.of("Bearer token-2");
            await(client.listTenants(null, null));
            assertEquals(2, idp.requests.get());
            assertEquals(List.of("Bearer token-1", "Bearer token-2"),
                    server.calls("ListTenants").stream().map(FakeRocia.Recorded::authorization).toList());

            server.acceptedHeaders = Set.of();
            RociaDbException error = failure(client.listTenants(null, null));
            assertTrue(error.isUnauthenticated());
            assertEquals(4, server.calls("ListTenants").size());
            assertEquals(3, idp.requests.get());
        }
    }

    @Test
    void aFailedRefreshReturnsTheOriginalUnauthenticated() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            idp.responder = n -> new FakeIdp.Response(500, "{}");
            server.acceptedHeaders = Set.of();
            RociaDbException error = failure(client.getDocument("t", "c", "a", JsonNode.class));
            assertTrue(error.isUnauthenticated());
            assertEquals(1, server.calls("GetDoc").size());
        }
    }

    @Test
    void permissionDeniedIsNotRetried() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            server.fail("ListTenants", Status.PERMISSION_DENIED, 1);
            assertTrue(failure(client.listTenants(null, null)).isPermissionDenied());
            assertEquals(1, idp.requests.get());
        }
    }

    @Test
    void anInMemoryUploadAndADownloadAreReplayedAfterUnauthenticated() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            server.acceptedHeaders = Set.of("Bearer token-2");
            byte[] data = "payload".getBytes(StandardCharsets.UTF_8);
            await(client.uploadFile("t", "b", "f", data, FileUploadOptions.defaults().withRequestId("same")));
            assertEquals(2, server.calls("Upload").size());
            assertEquals(1, server.files.get("t/b").size());

            server.acceptedHeaders = Set.of("Bearer token-3");
            assertEquals("payload", new String(await(client.downloadFile("t", "b", "f")), StandardCharsets.UTF_8));
            assertEquals(2, server.calls("Download").size());
        }
    }

    @Test
    void aChunkedUploadIsNotReplayed() {
        try (RociaDbClient client = Support.withAuth(server, idp)) {
            server.acceptedHeaders = Set.of("Bearer token-2");
            byte[] data = "payload".getBytes(StandardCharsets.UTF_8);
            RociaDbException error = failure(client.uploadFileChunked("t", "b", "f",
                    new java.io.ByteArrayInputStream(data),
                    FileStreamUploadOptions.of(data.length, RociaDbClient.sha256(data))));
            assertTrue(error.isUnauthenticated());
            assertEquals(1, server.calls("Upload").size());
        }
    }

    @Test
    void concurrentRefreshesAreCoalesced() throws Exception {
        idp.delay = Duration.ofMillis(200);
        TokenManager manager = TokenManager.create(HttpClient.newHttpClient(), idp.tokenUrl(), "id", "secret").join();
        assertEquals(1, idp.requests.get());
        List<CompletableFuture<Void>> refreshes = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            refreshes.add(manager.refreshNow());
        }
        CompletableFuture.allOf(refreshes.toArray(CompletableFuture[]::new)).join();
        assertEquals(2, idp.requests.get());
        assertEquals("Bearer token-2", manager.currentHeader());

        // A failure is shared too, and the next caller after it settles makes its own attempt.
        idp.responder = n -> new FakeIdp.Response(503, "{}");
        List<CompletableFuture<Void>> failing = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            failing.add(manager.refreshNow());
        }
        for (CompletableFuture<Void> f : failing) {
            assertEquals(RociaDbException.Kind.AUTH, failure(f).kind());
        }
        assertEquals(3, idp.requests.get());
        assertEquals("Bearer token-2", manager.currentHeader(), "a failed refresh keeps the cached token");
    }

    @Test
    void ensureFreshOnlyRefreshesNearExpiry() {
        TokenManager manager = TokenManager.create(HttpClient.newHttpClient(), idp.tokenUrl(), "id", "secret").join();
        manager.ensureFresh(Duration.ofSeconds(5)).join();
        assertEquals(1, idp.requests.get());
        manager.ensureFresh(Duration.ofSeconds(601)).join();
        assertEquals(2, idp.requests.get());
    }

    @Test
    void refreshIntervalIsTwoThirdsOfTheLifetime() {
        TokenManager manager = TokenManager.create(HttpClient.newHttpClient(), idp.tokenUrl(), "id", "secret").join();
        Duration interval = manager.refreshInterval();
        assertTrue(interval.compareTo(Duration.ofSeconds(399)) >= 0 && interval.compareTo(Duration.ofSeconds(400)) <= 0,
                interval::toString);
    }

    @Test
    void theBackgroundTaskRefreshesAndHonoursRequestRefresh() throws Exception {
        idp.responder = n -> FakeIdp.Response.ok("token-" + n, 3);
        TokenManager manager = TokenManager.create(HttpClient.newHttpClient(), idp.tokenUrl(), "id", "secret").join();
        // A 3-second token: the refresh is due at the five-second floor, clamped to the 3 seconds left.
        assertTrue(manager.refreshInterval().compareTo(Duration.ofSeconds(3)) <= 0);
        idp.responder = n -> FakeIdp.Response.ok("token-" + n, 600);
        try (AutoCloseable task = manager.spawnRefresh(Duration.ofHours(1))) {
            manager.requestRefresh();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (idp.requests.get() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(2, idp.requests.get());
        }
    }

    @Test
    void backoffDrawsFromTheUpperHalfOfItsCeiling() {
        for (int i = 0; i < 200; i++) {
            Duration first = TokenManager.backoff(1);
            assertTrue(first.toMillis() >= 500 && first.toMillis() <= 1000, first::toString);
            Duration late = TokenManager.backoff(12);
            assertTrue(late.toMillis() >= 15_000 && late.toMillis() <= 30_000, late::toString);
        }
    }
}
