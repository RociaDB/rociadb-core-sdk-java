package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class BuilderTest {
    private static RociaDbException config(RociaDbBuilder builder) {
        RociaDbException error = failure(builder.build());
        assertEquals(RociaDbException.Kind.CONFIG, error.kind(), error::getMessage);
        return error;
    }

    @Test
    void rejectsAHostThatIsNotABareAddress() {
        config(new RociaDbBuilder().disableAuth().host("http://127.0.0.1:50051/v1"));
        config(new RociaDbBuilder().disableAuth().host("http://127.0.0.1:50051?x=1"));
        config(new RociaDbBuilder().disableAuth().host("http://127.0.0.1:50051#f"));
        config(new RociaDbBuilder().disableAuth().host("127.0.0.1:50051"));
        config(new RociaDbBuilder().disableAuth().host("ftp://127.0.0.1"));
        assertEquals(new RociaDbBuilder.Endpoint("example.com", 443, true),
                RociaDbBuilder.parseHost("https://example.com/"));
        assertEquals(new RociaDbBuilder.Endpoint("::1", 50051, false), RociaDbBuilder.parseHost("http://[::1]:50051"));
    }

    @Test
    void rejectsZeroSettings() {
        config(new RociaDbBuilder().disableAuth().connectTimeout(Duration.ZERO));
        config(new RociaDbBuilder().disableAuth().requestTimeout(Duration.ZERO));
        config(new RociaDbBuilder().disableAuth().maxFileBytes(0));
        config(new RociaDbBuilder().disableAuth().maxDecodingMessageSize(0));
    }

    @Test
    void aDeadAddressIsAConnectionError() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        RociaDbException error = failure(new RociaDbBuilder().disableAuth()
                .host("http://127.0.0.1:" + port).connectTimeout(Duration.ofSeconds(2)).build());
        assertEquals(RociaDbException.Kind.CONNECTION, error.kind());
    }

    @Test
    void buildDialsARealServer() throws Exception {
        try (FakeRocia fake = new FakeRocia()) {
            Server netty = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                    .fallbackHandlerRegistry(new io.grpc.util.MutableHandlerRegistry())
                    .build().start();
            try {
                RociaDbClient client = new RociaDbBuilder().disableAuth()
                        .host("http://127.0.0.1:" + netty.getPort())
                        .http2KeepAlive(Duration.ofSeconds(30), Duration.ofSeconds(5))
                        .maxDecodingMessageSize(8 * 1024 * 1024)
                        .build().join();
                RociaDbException error = failure(client.listTenants(null, null));
                assertEquals(io.grpc.Status.Code.UNIMPLEMENTED, error.code().orElseThrow());
                client.close();
                client.close();
            } finally {
                netty.shutdownNow();
            }
        }
    }

    @Test
    void neverPrintsCredentials() {
        String text = new RociaDbBuilder().authClientCredentials("https://idp/token", "the-id", "the-secret").toString();
        assertFalse(text.contains("the-id"));
        assertFalse(text.contains("the-secret"));
        assertFalse(text.contains("https://idp/token"));
        assertTrue(new TokenResponse("abc", 1, "Bearer").toString().contains("redacted"));
        assertThrows(NullPointerException.class, () -> new RociaDbBuilder().host(null));
    }

    @Test
    void aBuilderCanBuildSeveralClients() throws Exception {
        try (FakeRocia fake = new FakeRocia()) {
            RociaDbBuilder builder = new RociaDbBuilder().disableAuth();
            RociaDbClient one = builder.buildWithChannel(fake.channel()).join();
            RociaDbClient two = builder.buildWithChannel(fake.channel()).join();
            await(one.listTenants(null, null));
            await(two.listTenants(null, null));
            one.close();
            two.close();
        }
    }
}
