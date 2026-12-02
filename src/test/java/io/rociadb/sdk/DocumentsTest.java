package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.grpc.Status;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import rocia.v1.Rocia;

class DocumentsTest {
    record Product(String sku, String label) {}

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
    void writesAndReadsADocumentIntoARecord() {
        await(client.putDocument("t", "products", "sku-1", new Product("sku-1", "Widget"),
                DocumentWriteOptions.defaults()));
        Product product = await(client.getDocument("t", "products", "sku-1", Product.class));
        assertEquals(new Product("sku-1", "Widget"), product);
        JsonNode tree = await(client.getDocument("t", "products", "sku-1", JsonNode.class));
        assertEquals("Widget", tree.get("label").asText());
    }

    @Test
    void generatesACollectionScopedRequestIdWhenNoneIsGiven() {
        await(client.putDocument("t", "products", "a", Map.of("x", 1), DocumentWriteOptions.defaults()));
        await(client.putDocument("t", "products", "b", Map.of("x", 1), DocumentWriteOptions.defaults()));
        await(client.deleteDocument("t", "products", "a", WriteOptions.defaults()));
        List<Rocia.PutDocRequest> puts = server.requests("PutDoc");
        assertTrue(puts.get(0).getRequestId().matches("put_document:products:[0-9a-f-]{36}"));
        assertFalse(puts.get(0).getRequestId().equals(puts.get(1).getRequestId()));
        Rocia.DeleteDocRequest delete = server.<Rocia.DeleteDocRequest>requests("DeleteDoc").get(0);
        assertTrue(delete.getRequestId().matches("delete_document:products:[0-9a-f-]{36}"));
    }

    @Test
    void forwardsACallerRequestId() {
        await(client.putDocument("t", "products", "a", Map.of("x", 1),
                DocumentWriteOptions.defaults().withRequestId("job-42:a")));
        assertEquals("job-42:a", server.<Rocia.PutDocRequest>requests("PutDoc").get(0).getRequestId());
    }

    @Test
    void aNodeBindingWritesTheNodeUnderTheSameKey() throws Exception {
        await(client.putDocument("t", "products", "sku-1", Map.of("sku", "sku-1"),
                DocumentWriteOptions.defaults().withNodeBinding(new NodeBinding("product", "catalog"))));
        Rocia.PutDocRequest doc = server.<Rocia.PutDocRequest>requests("PutDoc").get(0);
        Rocia.PutNodeRequest node = server.<Rocia.PutNodeRequest>requests("PutNode").get(0);
        assertEquals("product:sku-1", node.getNodeId());
        assertEquals("catalog", node.getGraph());
        assertEquals(doc.getRequestId(), node.getRequestId());
        JsonNode properties = Json.MAPPER.readTree(node.getJson().toByteArray());
        assertEquals("products", properties.get("collection").asText());
        assertEquals("sku-1", properties.get("id").asText());
    }

    @Test
    void anUnknownDocumentIsNotFound() {
        RociaDbException error = failure(client.getDocument("t", "products", "missing", JsonNode.class));
        assertEquals(RociaDbException.Kind.STATUS, error.kind());
        assertTrue(error.isNotFound());
        assertEquals("not_found", error.reason().orElseThrow());
        assertEquals("get_document", error.operation().orElseThrow());
    }

    @Test
    void listingSendsTwentyByDefaultAndPaginatesUntilTheCursorIsAbsent() {
        for (int i = 0; i < 25; i++) {
            await(client.putDocument("t", "c", String.format("doc-%02d", i), Map.of("i", i),
                    DocumentWriteOptions.defaults()));
        }
        DocumentPage<JsonNode> first = await(client.listDocuments("t", "c", JsonNode.class, null, null));
        assertEquals(20, server.<Rocia.ListDocRequest>requests("ListDoc").get(0).getPage().getLimit());
        assertEquals(20, first.items().size());
        assertEquals(25, first.totalCount());
        assertEquals("doc-00", first.ids().get(0));
        DocumentPage<JsonNode> second =
                await(client.listDocuments("t", "c", JsonNode.class, null, first.nextCursor().orElseThrow()));
        assertEquals(5, second.items().size());
        assertTrue(second.nextCursor().isEmpty());
    }

    @Test
    void aZeroOrNegativeLimitIsRefusedLocally() {
        RociaDbException zero = failure(client.listDocuments("t", "c", JsonNode.class, 0, null));
        assertEquals(RociaDbException.Kind.VALIDATION, zero.kind());
        assertEquals("page limit must be greater than zero", zero.getMessage());
        assertEquals(RociaDbException.Kind.VALIDATION, failure(client.listTenants(-1, null)).kind());
        assertTrue(server.calls("ListDoc").isEmpty());
        assertTrue(server.calls("ListTenants").isEmpty());
    }

    @Test
    void aDecodeErrorNamesTheItem() {
        await(client.putDocument("t", "c", "a", Map.of("sku", "a", "label", "x"), DocumentWriteOptions.defaults()));
        await(client.putDocument("t", "c", "b", List.of(1, 2), DocumentWriteOptions.defaults()));
        RociaDbException error = failure(client.listDocuments("t", "c", Product.class, null, null));
        assertEquals(RociaDbException.Kind.DECODE, error.kind());
        assertTrue(error.getMessage().contains("item 1: "), error.getMessage());
    }

    @Test
    void anUnencodableValueIsAnEncodeError() {
        Object unencodable = new Object();
        RociaDbException error =
                failure(client.putDocument("t", "c", "a", unencodable, DocumentWriteOptions.defaults()));
        assertEquals(RociaDbException.Kind.ENCODE, error.kind());
        assertTrue(server.calls("PutDoc").isEmpty());
    }

    @Test
    void searchesAndQueriesEncodeTheirValues() throws Exception {
        await(client.putDocument("t", "c", "a", Map.of("status", "active", "tier", "gold"),
                DocumentWriteOptions.defaults()));
        await(client.putDocument("t", "c", "b", Map.of("status", "active", "tier", "bronze"),
                DocumentWriteOptions.defaults()));
        DocumentPage<JsonNode> found = await(client.searchDocuments("t", "c", "tier", "gold", JsonNode.class, 5, null));
        assertEquals(List.of("a"), found.ids());
        assertEquals("\"gold\"",
                server.<Rocia.FindByFieldRequest>requests("FindByField").get(0).getValueJson().toStringUtf8());

        DocumentPage<JsonNode> queried = await(client.queryDocuments("t", "c",
                List.of(new DocumentQueryFilter("status", DocumentQueryOperator.EQ, List.of("active")),
                        new DocumentQueryFilter("tier", DocumentQueryOperator.IN, List.of("gold", "silver"))),
                List.of(new DocumentQuerySort("tier", DocumentQuerySortDirection.DESC)),
                JsonNode.class, null, null));
        assertEquals(List.of("a"), queried.ids());
        Rocia.QueryDocRequest request = server.<Rocia.QueryDocRequest>requests("QueryDoc").get(0);
        assertEquals(Rocia.QueryOperator.QUERY_OPERATOR_IN, request.getFilters(1).getOperator());
        assertEquals(2, request.getFilters(1).getValuesJsonCount());
        assertEquals(Rocia.SortDirection.SORT_DIRECTION_DESC, request.getSort(0).getDirection());
    }

    @Test
    void listsCollectionsWithTheirCounts() {
        await(client.putDocument("t", "a", "1", Map.of(), DocumentWriteOptions.defaults()));
        await(client.putDocument("t", "a", "2", Map.of(), DocumentWriteOptions.defaults()));
        await(client.putDocument("t", "b", "1", Map.of(), DocumentWriteOptions.defaults()));
        Page<CollectionInfo> page = await(client.listCollections("t", null, null));
        assertEquals(List.of(new CollectionInfo("a", 2), new CollectionInfo("b", 1)), page.items());
    }

    @Test
    void listsTenants() {
        await(client.putDocument("t1", "a", "1", Map.of(), DocumentWriteOptions.defaults()));
        await(client.putDocument("t2", "a", "1", Map.of(), DocumentWriteOptions.defaults()));
        assertEquals(List.of("t1", "t2"), await(client.listTenants(null, null)).items());
    }

    @Test
    void aStatusCarriesItsCode() {
        server.fail("GetDoc", Status.PERMISSION_DENIED, 1);
        RociaDbException error = failure(client.getDocument("t", "c", "a", JsonNode.class));
        assertTrue(error.isPermissionDenied());
        assertEquals(Status.Code.PERMISSION_DENIED, error.code().orElseThrow());
    }
}
