package io.rociadb.sdk;

import static io.rociadb.sdk.Support.await;
import static io.rociadb.sdk.Support.failure;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import rocia.v1.Rocia;

class GraphTest {
    record Weight(int weight) {}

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

    private void node(String id) {
        await(client.putNode("t", "g", id, Map.of("id", id), WriteOptions.defaults()));
    }

    @Test
    void writesAndReadsANode() {
        node("product:1");
        JsonNode value = await(client.getNode("t", "g", "product:1", JsonNode.class));
        assertEquals("product:1", value.get("id").asText());
        assertTrue(server.<Rocia.PutNodeRequest>requests("PutNode").get(0).getRequestId()
                .matches("put_node:[0-9a-f-]{36}"));
        assertTrue(failure(client.getNode("t", "g", "missing", JsonNode.class)).isNotFound());
    }

    @Test
    void putNodesBoundsConcurrencyAndOrdersDuplicateIds() {
        server.delay("PutNode", Duration.ofMillis(30));
        List<NodeInput> nodes = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            nodes.add(NodeInput.of("n" + i, Map.of("i", i)));
        }
        for (int v = 0; v < 5; v++) {
            nodes.add(NodeInput.of("dup", Map.of("v", v)).withRequestId("dup-" + v));
        }
        await(client.putNodes("t", "g", nodes));
        assertEquals(45, server.calls("PutNode").size());
        int max = server.maxInFlight.get("PutNode").get();
        assertTrue(max <= 10 && max > 1, "max in flight " + max);
        List<String> dupKeys = server.<Rocia.PutNodeRequest>requests("PutNode").stream()
                .filter(r -> r.getNodeId().equals("dup")).map(Rocia.PutNodeRequest::getRequestId).toList();
        assertEquals(List.of("dup-0", "dup-1", "dup-2", "dup-3", "dup-4"), dupKeys);
        assertEquals(4, await(client.getNode("t", "g", "dup", JsonNode.class)).get("v").asInt());
    }

    @Test
    void aBatchStopsAtTheFirstError() {
        server.fail("PutNode", Status.INVALID_ARGUMENT, 1);
        List<NodeInput> nodes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            nodes.add(NodeInput.of("n" + i, Map.of()));
        }
        RociaDbException error = failure(client.putNodes("t", "g", nodes));
        assertTrue(error.isInvalidArgument());
    }

    @Test
    void anEdgeRoundTripsAndFeedsBackIntoAWrite() {
        node("a");
        node("b");
        await(client.addEdge("t", "g", EdgeInput.builder()
                .edgeId("e1").from("a").to("b").label("likes").value(new Weight(1)).build()));
        Edge<Weight> edge = await(client.getEdge("t", "g", "e1", Weight.class));
        assertEquals(new Edge<>("e1", "a", "b", "likes", new Weight(1)), edge);
        await(client.addEdge("t", "g", EdgeInput.of(edge.edgeId(), edge.from(), edge.to(), edge.label(),
                new Weight(edge.value().weight() + 1))));
        assertEquals(2, await(client.getEdge("t", "g", "e1", Weight.class)).value().weight());
        assertTrue(server.<Rocia.AddEdgeRequest>requests("AddEdge").get(0).getRequestId()
                .matches("add_edge:[0-9a-f-]{36}"));
    }

    @Test
    void edgeRulesSurfaceAsPredicates() {
        node("a");
        node("b");
        await(client.addEdge("t", "g", EdgeInput.of("e1", "a", "b", "likes", Map.of())));
        assertTrue(failure(client.addEdge("t", "g", EdgeInput.of("e2", "a", "b", "likes", Map.of())))
                .isAlreadyExists());
        assertTrue(failure(client.addEdge("t", "g", EdgeInput.of("e3", "a", "zzz", "likes", Map.of())))
                .isNotFound());
        await(client.deleteEdge("t", "g", "e1", WriteOptions.defaults()));
        await(client.deleteEdge("t", "g", "e1", WriteOptions.defaults()));
        assertTrue(server.<Rocia.DeleteEdgeRequest>requests("DeleteEdge").get(0).getRequestId()
                .matches("delete_edge:[0-9a-f-]{36}"));
        assertTrue(failure(client.getEdge("t", "g", "e1", JsonNode.class)).isNotFound());
    }

    @Test
    void neighborsWithAndWithoutPayloads() {
        node("hub");
        List<EdgeInput> edges = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            node(String.format("leaf-%02d", i));
            edges.add(EdgeInput.of("e" + i, "hub", String.format("leaf-%02d", i), "to", Map.of()));
        }
        await(client.addEdges("t", "g", edges));

        Page<Neighbor> out = await(client.neighborsOut("t", "g", "hub", "to", 10, null));
        assertEquals(10, out.items().size());
        assertEquals("leaf-00", out.items().get(0).nodeId());
        assertTrue(out.nextCursor().isPresent());

        Page<Neighbor> in = await(client.neighborsIn("t", "g", "leaf-03", "to", null, null));
        assertEquals(List.of(new Neighbor("hub", "e3")), in.items());

        Page<NeighborNode<JsonNode>> withNodes =
                await(client.neighborNodesOut("t", "g", "hub", "to", JsonNode.class, 5, null));
        assertEquals(5, withNodes.items().size());
        assertEquals("leaf-04", withNodes.items().get(4).value().get("id").asText());

        List<NeighborNode<JsonNode>> all =
                await(client.getOutgoingNeighborNodes("t", "g", "hub", "to", JsonNode.class));
        assertEquals(60, all.size());
        assertEquals("leaf-59", all.get(59).nodeId());
        List<Rocia.NeighborsOutRequest> requests = server.requests("NeighborsOut");
        assertEquals(50, requests.get(requests.size() - 1).getPage().getLimit());

        List<NeighborNode<JsonNode>> incoming =
                await(client.getIncomingNeighborNodes("t", "g", "leaf-07", "to", JsonNode.class));
        assertEquals("hub", incoming.get(0).nodeId());
        assertEquals("e7", incoming.get(0).edgeId());
    }

    @Test
    void listsGraphsAndNodes() {
        node("a");
        await(client.putNode("t", "other", "x", Map.of(), WriteOptions.defaults()));
        assertEquals(List.of("g", "other"), await(client.listGraphs("t", null, null)).items());
        assertEquals(List.of("a"), await(client.listNodes("t", "g", null, null)).items());
        Page<String> unknown = await(client.listNodes("t", "nope", null, null));
        assertTrue(unknown.items().isEmpty());
        assertTrue(unknown.nextCursor().isEmpty());
    }
}
