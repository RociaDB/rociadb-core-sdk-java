package io.rociadb.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

/**
 * The README's examples, verbatim apart from how the client is built, so a renamed method or
 * class breaks the build rather than the documentation.
 */
class ReadmeExamplesTest {
    @Test
    void quickStartAndConventions() throws Exception {
        try (FakeRocia server = new FakeRocia();
                RociaDbClient client = new RociaDbBuilder().disableAuth().buildWithChannel(server.channel()).join()) {
            // --- Quick start
            client.putDocument("tenant-1", "products", "sku-123",
                    Map.of("sku", "sku-123", "label", "Widget"),
                    DocumentWriteOptions.defaults().withNodeBinding(new NodeBinding("product", "catalog")))
                .join();

            JsonNode product = client.getDocument("tenant-1", "products", "sku-123", JsonNode.class).join();
            System.out.println("product = " + product);

            client.putNode("tenant-1", "catalog", "group:grp-1", Map.of("name", "Widgets"),
                    WriteOptions.defaults()).join();
            client.addEdge("tenant-1", "catalog", EdgeInput.builder()
                    .edgeId("edge-1").from("product:sku-123").to("group:grp-1")
                    .label("belongs_to").value(Map.of("weight", 1))
                    .build()).join();

            client.uploadFile("tenant-1", "assets", "manual.txt",
                    "hello RociaDB".getBytes(StandardCharsets.UTF_8),
                    FileUploadOptions.defaults().withContentType("text/plain")).join();

            // --- Idempotency keys
            client.putDocument("tenant-1", "products", "sku-123", Map.of("sku", "sku-123"),
                    DocumentWriteOptions.defaults().withRequestId("reindex-job-42:sku-123")).join();
            client.deleteDocument("tenant-1", "products", "sku-124",
                    WriteOptions.defaults().withRequestId("cleanup-7:sku-124")).join();

            // --- Pagination
            String cursor = null;
            int seen = 0;
            do {
                DocumentPage<JsonNode> page =
                        client.listDocuments("tenant-1", "products", JsonNode.class, 100, cursor).join();
                page.items().forEach(System.out::println);
                seen += page.items().size();
                cursor = page.nextCursor().orElse(null);
            } while (cursor != null);
            assertEquals(1, seen);

            // --- Typed errors
            boolean absent = false;
            try {
                client.getDocument("tenant-1", "products", "sku-999", JsonNode.class).join();
            } catch (CompletionException e) {
                RociaDbException error = RociaDbException.unwrap(e).orElseThrow(() -> e);
                if (error.isNotFound()) {
                    absent = true;
                } else {
                    throw error;
                }
            }
            assertTrue(absent);

            // --- Retrying ABORTED
            RetryPolicy policy = RetryPolicy.defaults()
                    .withMaxAttempts(5)
                    .withBaseDelay(Duration.ofMillis(50));
            WriteOptions options = WriteOptions.defaults().withRequestId("import-batch-7:node-1");
            client.retry(policy,
                    () -> client.putNode("tenant-1", "catalog", "node-1", Map.of("ok", true), options)).join();

            assertEquals("Widgets", client.getNode("tenant-1", "catalog", "group:grp-1", JsonNode.class).join()
                    .get("name").asText());
        }
    }
}
