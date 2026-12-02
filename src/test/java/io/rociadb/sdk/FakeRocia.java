package io.rociadb.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import rocia.v1.DocumentServiceGrpc;
import rocia.v1.FileServiceGrpc;
import rocia.v1.GraphServiceGrpc;
import rocia.v1.Rocia;
import rocia.v1.TenantServiceGrpc;

/**
 * An in-process RociaDB stand-in for the tests: an in-memory store behind the four services,
 * scripted per-RPC failures and delays, a recorder of every request with the
 * {@code authorization} header it carried, and optional bearer-token checking.
 *
 * <p>Its fidelity is limited to what the client tests need: it proves things about the client,
 * never about the real server. Pagination uses the last returned key as the cursor; queries
 * support EQ and IN only.
 */
final class FakeRocia implements AutoCloseable {
    static final Metadata.Key<String> AUTHORIZATION =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> REASON = Metadata.Key.of("reason", Metadata.ASCII_STRING_MARSHALLER);
    private static final Context.Key<String> AUTH_HEADER = Context.key("authorization");

    record Recorded(String rpc, String authorization, Message request) {}

    final String name = "fake-rocia-" + UUID.randomUUID();
    final Server server;
    final ConcurrentLinkedQueue<Recorded> recorded = new ConcurrentLinkedQueue<>();
    private final Map<String, ConcurrentLinkedDeque<Status>> failures = new ConcurrentHashMap<>();
    private final Map<String, Duration> delays = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();
    final Map<String, AtomicInteger> maxInFlight = new ConcurrentHashMap<>();
    /** When non-null, only these bearer headers are accepted; anything else is UNAUTHENTICATED. */
    volatile Set<String> acceptedHeaders;

    // tenant -> collection -> id -> json
    final Map<String, Map<String, TreeMap<String, ByteString>>> documents = new ConcurrentHashMap<>();
    // tenant/graph -> node id -> json
    final Map<String, TreeMap<String, ByteString>> nodes = new ConcurrentHashMap<>();
    // tenant/graph -> edge id -> edge
    final Map<String, TreeMap<String, Rocia.AddEdgeRequest>> edges = new ConcurrentHashMap<>();
    // tenant/bucket -> file id -> file
    final Map<String, TreeMap<String, StoredFile>> files = new ConcurrentHashMap<>();
    final Set<String> tenants = ConcurrentHashMap.newKeySet();
    /** Every upload stream the server saw, committed or not, message by message. */
    final ConcurrentLinkedQueue<List<Rocia.UploadRequest>> uploadStreams = new ConcurrentLinkedQueue<>();
    /** Replaces the bytes served by Download for a file id, to simulate corruption. */
    final Map<String, byte[]> tamperedDownloads = new ConcurrentHashMap<>();

    record StoredFile(byte[] data, String contentType, byte[] checksum, String createdAt, String updatedAt) {}

    FakeRocia() throws IOException {
        ServerInterceptor capture = new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(
                    ServerCall<Q, R> call, Metadata headers, ServerCallHandler<Q, R> next) {
                Context context = Context.current().withValue(AUTH_HEADER, headers.get(AUTHORIZATION));
                return Contexts.interceptCall(context, call, headers, next);
            }
        };
        server = InProcessServerBuilder.forName(name)
                .addService(ServerInterceptors.intercept(new Documents(), capture))
                .addService(ServerInterceptors.intercept(new Graph(), capture))
                .addService(ServerInterceptors.intercept(new Files(), capture))
                .addService(ServerInterceptors.intercept(new Tenants(), capture))
                .build()
                .start();
    }

    private final ConcurrentLinkedQueue<ManagedChannel> channels = new ConcurrentLinkedQueue<>();

    /** A new channel to this server, shut down by {@link #close()}. */
    ManagedChannel channel() {
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        channels.add(channel);
        return channel;
    }

    /** The next {@code times} calls of {@code rpc} fail with {@code status}. */
    void fail(String rpc, Status status, int times) {
        ConcurrentLinkedDeque<Status> queue = failures.computeIfAbsent(rpc, k -> new ConcurrentLinkedDeque<>());
        for (int i = 0; i < times; i++) {
            queue.add(status);
        }
    }

    void delay(String rpc, Duration delay) {
        delays.put(rpc, delay);
    }

    List<Recorded> calls(String rpc) {
        return recorded.stream().filter(r -> r.rpc().equals(rpc)).toList();
    }

    @SuppressWarnings("unchecked")
    <M extends Message> List<M> requests(String rpc) {
        return calls(rpc).stream().map(r -> (M) r.request()).toList();
    }

    @Override
    public void close() {
        channels.forEach(ManagedChannel::shutdownNow);
        server.shutdownNow();
    }

    static StatusRuntimeException error(Status status, String reason) {
        Metadata trailers = new Metadata();
        trailers.put(REASON, reason);
        return status.asRuntimeException(trailers);
    }

    /** Records, checks auth, applies scripted delays and failures, then runs {@code body}. */
    private <Q extends Message, R> void handle(String rpc, Q request, StreamObserver<R> out, Function<Q, R> body) {
        String header = AUTH_HEADER.get();
        recorded.add(new Recorded(rpc, header, request));
        AtomicInteger current = inFlight.computeIfAbsent(rpc, k -> new AtomicInteger());
        int now = current.incrementAndGet();
        maxInFlight.computeIfAbsent(rpc, k -> new AtomicInteger()).accumulateAndGet(now, Math::max);
        // The call stops counting as in flight before its answer is sent: once the client has the
        // answer it may start the next call, and that one must not be counted alongside this one.
        boolean[] counted = {true};
        StreamObserver<R> answer = new StreamObserver<>() {
            private void leave() {
                if (counted[0]) {
                    counted[0] = false;
                    current.decrementAndGet();
                }
            }

            @Override
            public void onNext(R value) {
                leave();
                out.onNext(value);
            }

            @Override
            public void onError(Throwable t) {
                leave();
                out.onError(t);
            }

            @Override
            public void onCompleted() {
                leave();
                out.onCompleted();
            }
        };
        handleCounted(rpc, request, answer, body, header);
        if (counted[0]) {
            current.decrementAndGet();
        }
    }

    private <Q extends Message, R> void handleCounted(
            String rpc, Q request, StreamObserver<R> out, Function<Q, R> body, String header) {
        try {
            Set<String> accepted = acceptedHeaders;
            if (accepted != null && (header == null || !accepted.contains(header))) {
                throw error(Status.UNAUTHENTICATED.withDescription("invalid token"), "unauthenticated");
            }
            Duration delay = delays.get(rpc);
            if (delay != null) {
                Thread.sleep(delay.toMillis());
            }
            ConcurrentLinkedDeque<Status> queue = failures.get(rpc);
            Status scripted = queue == null ? null : queue.poll();
            if (scripted != null) {
                throw error(scripted, scripted.getCode().name().toLowerCase());
            }
            R response = body.apply(request);
            out.onNext(response);
            out.onCompleted();
        } catch (StatusRuntimeException e) {
            out.onError(e);
        } catch (InterruptedException e) {
            out.onError(Status.CANCELLED.asRuntimeException());
        }
    }

    private static <V> Page<V> paginate(TreeMap<String, V> map, Rocia.PageRequest page) {
        int limit = page.hasLimit() ? page.getLimit() : 50;
        if (page.hasLimit() && limit == 0) {
            throw error(Status.INVALID_ARGUMENT.withDescription("limit must be > 0"), "invalid_argument");
        }
        if (limit > 200) {
            throw error(Status.INVALID_ARGUMENT.withDescription("limit too large"), "invalid_argument");
        }
        Map<String, V> tail = page.getCursor().isEmpty() ? map : map.tailMap(page.getCursor(), false);
        List<String> keys = new ArrayList<>();
        List<V> values = new ArrayList<>();
        for (Map.Entry<String, V> entry : tail.entrySet()) {
            if (keys.size() == limit) {
                break;
            }
            keys.add(entry.getKey());
            values.add(entry.getValue());
        }
        boolean more = tail.size() > keys.size();
        return new Page<>(keys, values, more ? keys.get(keys.size() - 1) : "");
    }

    record Page<V>(List<String> keys, List<V> values, String next) {
        Rocia.PageResponse response() {
            return Rocia.PageResponse.newBuilder().setNextCursor(next).build();
        }
    }

    private static TreeMap<String, ByteString> collection(
            Map<String, Map<String, TreeMap<String, ByteString>>> docs, String tenant, String collection) {
        return docs.computeIfAbsent(tenant, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(collection, k -> new TreeMap<>());
    }

    private static JsonNode parse(ByteString json) {
        try {
            return Json.MAPPER.readTree(json.toByteArray());
        } catch (IOException e) {
            throw error(Status.INVALID_ARGUMENT.withDescription("invalid json"), "invalid_argument");
        }
    }

    final class Documents extends DocumentServiceGrpc.DocumentServiceImplBase {
        @Override
        public void putDoc(Rocia.PutDocRequest request, StreamObserver<Empty> out) {
            handle("PutDoc", request, out, r -> {
                synchronized (documents) {
                    parse(r.getJson());
                    collection(documents, r.getTenantId(), r.getCollection()).put(r.getId(), r.getJson());
                    tenants.add(r.getTenantId());
                }
                return Empty.getDefaultInstance();
            });
        }

        @Override
        public void getDoc(Rocia.GetDocRequest request, StreamObserver<Rocia.GetDocResponse> out) {
            handle("GetDoc", request, out, r -> {
                synchronized (documents) {
                    ByteString json = collection(documents, r.getTenantId(), r.getCollection()).get(r.getId());
                    if (json == null) {
                        throw error(Status.NOT_FOUND.withDescription("document not found"), "not_found");
                    }
                    return Rocia.GetDocResponse.newBuilder().setJson(json).build();
                }
            });
        }

        @Override
        public void deleteDoc(Rocia.DeleteDocRequest request, StreamObserver<Empty> out) {
            handle("DeleteDoc", request, out, r -> {
                synchronized (documents) {
                    collection(documents, r.getTenantId(), r.getCollection()).remove(r.getId());
                }
                return Empty.getDefaultInstance();
            });
        }

        @Override
        public void listDoc(Rocia.ListDocRequest request, StreamObserver<Rocia.ListDocResponse> out) {
            handle("ListDoc", request, out, r -> {
                synchronized (documents) {
                    TreeMap<String, ByteString> docs = collection(documents, r.getTenantId(), r.getCollection());
                    Page<ByteString> page = paginate(docs, r.getPage());
                    return Rocia.ListDocResponse.newBuilder()
                            .addAllJson(page.values())
                            .addAllIds(page.keys())
                            .setTotalCount(docs.size())
                            .setPage(page.response())
                            .build();
                }
            });
        }

        private TreeMap<String, ByteString> matching(
                String tenant, String collection, Function<JsonNode, Boolean> predicate) {
            TreeMap<String, ByteString> matched = new TreeMap<>();
            for (Map.Entry<String, ByteString> entry : collection(documents, tenant, collection).entrySet()) {
                if (predicate.apply(parse(entry.getValue()))) {
                    matched.put(entry.getKey(), entry.getValue());
                }
            }
            return matched;
        }

        @Override
        public void findByField(Rocia.FindByFieldRequest request, StreamObserver<Rocia.FindByFieldResponse> out) {
            handle("FindByField", request, out, r -> {
                synchronized (documents) {
                    JsonNode value = parse(r.getValueJson());
                    if (value.isContainerNode()) {
                        throw error(Status.INVALID_ARGUMENT.withDescription("value must be a scalar"),
                                "invalid_argument");
                    }
                    TreeMap<String, ByteString> matched = matching(r.getTenantId(), r.getCollection(),
                            doc -> value.equals(doc.get(r.getField())));
                    Page<ByteString> page = paginate(matched, r.getPage());
                    return Rocia.FindByFieldResponse.newBuilder()
                            .addAllJson(page.values())
                            .addAllIds(page.keys())
                            .setTotalCount(matched.size())
                            .setPage(page.response())
                            .build();
                }
            });
        }

        @Override
        public void queryDoc(Rocia.QueryDocRequest request, StreamObserver<Rocia.QueryDocResponse> out) {
            handle("QueryDoc", request, out, r -> {
                synchronized (documents) {
                    TreeMap<String, ByteString> matched = matching(r.getTenantId(), r.getCollection(), doc -> {
                        for (Rocia.QueryFilter filter : r.getFiltersList()) {
                            JsonNode field = doc.get(filter.getField());
                            boolean any = false;
                            for (ByteString value : filter.getValuesJsonList()) {
                                any |= parse(value).equals(field);
                            }
                            if (!any) {
                                return false;
                            }
                        }
                        return true;
                    });
                    Page<ByteString> page = paginate(matched, r.getPage());
                    return Rocia.QueryDocResponse.newBuilder()
                            .addAllJson(page.values())
                            .addAllIds(page.keys())
                            .setTotalCount(matched.size())
                            .setPage(page.response())
                            .build();
                }
            });
        }

        @Override
        public void listCollections(
                Rocia.ListCollectionsRequest request, StreamObserver<Rocia.ListCollectionsResponse> out) {
            handle("ListCollections", request, out, r -> {
                synchronized (documents) {
                    TreeMap<String, Long> counts = new TreeMap<>();
                    documents.getOrDefault(r.getTenantId(), Map.of()).forEach((name, docs) -> {
                        if (!docs.isEmpty()) {
                            counts.put(name, (long) docs.size());
                        }
                    });
                    Page<Long> page = paginate(counts, r.getPage());
                    Rocia.ListCollectionsResponse.Builder response = Rocia.ListCollectionsResponse.newBuilder();
                    for (int i = 0; i < page.keys().size(); i++) {
                        response.addCollections(Rocia.CollectionInfo.newBuilder()
                                .setCollection(page.keys().get(i))
                                .setCount(page.values().get(i)));
                    }
                    return response.setPage(page.response()).build();
                }
            });
        }
    }

    private static String scope(String tenant, String name) {
        return tenant + "/" + name;
    }

    final class Graph extends GraphServiceGrpc.GraphServiceImplBase {
        private TreeMap<String, ByteString> nodesOf(String tenant, String graph) {
            return nodes.computeIfAbsent(scope(tenant, graph), k -> new TreeMap<>());
        }

        private TreeMap<String, Rocia.AddEdgeRequest> edgesOf(String tenant, String graph) {
            return edges.computeIfAbsent(scope(tenant, graph), k -> new TreeMap<>());
        }

        @Override
        public void putNode(Rocia.PutNodeRequest request, StreamObserver<Empty> out) {
            handle("PutNode", request, out, r -> {
                if (!parse(r.getJson()).isObject()) {
                    throw error(Status.INVALID_ARGUMENT.withDescription("node must be an object"), "invalid_argument");
                }
                synchronized (nodes) {
                    nodesOf(r.getTenantId(), r.getGraph()).put(r.getNodeId(), r.getJson());
                    tenants.add(r.getTenantId());
                }
                return Empty.getDefaultInstance();
            });
        }

        @Override
        public void getNode(Rocia.GetNodeRequest request, StreamObserver<Rocia.GetNodeResponse> out) {
            handle("GetNode", request, out, r -> {
                synchronized (nodes) {
                    ByteString json = nodesOf(r.getTenantId(), r.getGraph()).get(r.getNodeId());
                    if (json == null) {
                        throw error(Status.NOT_FOUND.withDescription("node not found"), "not_found");
                    }
                    return Rocia.GetNodeResponse.newBuilder().setJson(json).build();
                }
            });
        }

        @Override
        public void addEdge(Rocia.AddEdgeRequest request, StreamObserver<Empty> out) {
            handle("AddEdge", request, out, r -> {
                synchronized (nodes) {
                    TreeMap<String, ByteString> graphNodes = nodesOf(r.getTenantId(), r.getGraph());
                    if (!graphNodes.containsKey(r.getFrom()) || !graphNodes.containsKey(r.getTo())) {
                        throw error(Status.NOT_FOUND.withDescription("endpoint not found"), "not_found");
                    }
                    for (Rocia.AddEdgeRequest existing : edgesOf(r.getTenantId(), r.getGraph()).values()) {
                        if (!existing.getEdgeId().equals(r.getEdgeId())
                                && existing.getFrom().equals(r.getFrom())
                                && existing.getTo().equals(r.getTo())
                                && existing.getLabel().equals(r.getLabel())) {
                            throw error(Status.ALREADY_EXISTS.withDescription("triplet taken"), "already_exists");
                        }
                    }
                    edgesOf(r.getTenantId(), r.getGraph()).put(r.getEdgeId(), r);
                }
                return Empty.getDefaultInstance();
            });
        }

        @Override
        public void getEdge(Rocia.GetEdgeRequest request, StreamObserver<Rocia.GetEdgeResponse> out) {
            handle("GetEdge", request, out, r -> {
                synchronized (nodes) {
                    Rocia.AddEdgeRequest edge = edgesOf(r.getTenantId(), r.getGraph()).get(r.getEdgeId());
                    if (edge == null) {
                        throw error(Status.NOT_FOUND.withDescription("edge not found"), "not_found");
                    }
                    return Rocia.GetEdgeResponse.newBuilder()
                            .setFrom(edge.getFrom())
                            .setTo(edge.getTo())
                            .setLabel(edge.getLabel())
                            .setJson(edge.getJson())
                            .build();
                }
            });
        }

        @Override
        public void deleteEdge(Rocia.DeleteEdgeRequest request, StreamObserver<Empty> out) {
            handle("DeleteEdge", request, out, r -> {
                synchronized (nodes) {
                    edgesOf(r.getTenantId(), r.getGraph()).remove(r.getEdgeId());
                }
                return Empty.getDefaultInstance();
            });
        }

        private TreeMap<String, Rocia.Neighbor> neighbors(String tenant, String graph, String node, String label,
                boolean outgoing) {
            TreeMap<String, Rocia.Neighbor> result = new TreeMap<>();
            for (Rocia.AddEdgeRequest edge : edgesOf(tenant, graph).values()) {
                if (!edge.getLabel().equals(label)) {
                    continue;
                }
                if (outgoing && edge.getFrom().equals(node)) {
                    result.put(edge.getTo() + "|" + edge.getEdgeId(), Rocia.Neighbor.newBuilder()
                            .setNodeId(edge.getTo()).setEdgeId(edge.getEdgeId()).build());
                } else if (!outgoing && edge.getTo().equals(node)) {
                    result.put(edge.getFrom() + "|" + edge.getEdgeId(), Rocia.Neighbor.newBuilder()
                            .setNodeId(edge.getFrom()).setEdgeId(edge.getEdgeId()).build());
                }
            }
            return result;
        }

        @Override
        public void neighborsOut(Rocia.NeighborsOutRequest request, StreamObserver<Rocia.NeighborsOutResponse> out) {
            handle("NeighborsOut", request, out, r -> {
                synchronized (nodes) {
                    Page<Rocia.Neighbor> page = paginate(
                            neighbors(r.getTenantId(), r.getGraph(), r.getFrom(), r.getLabel(), true), r.getPage());
                    return Rocia.NeighborsOutResponse.newBuilder()
                            .addAllNeighbors(page.values()).setPage(page.response()).build();
                }
            });
        }

        @Override
        public void neighborsIn(Rocia.NeighborsInRequest request, StreamObserver<Rocia.NeighborsInResponse> out) {
            handle("NeighborsIn", request, out, r -> {
                synchronized (nodes) {
                    Page<Rocia.Neighbor> page = paginate(
                            neighbors(r.getTenantId(), r.getGraph(), r.getTo(), r.getLabel(), false), r.getPage());
                    return Rocia.NeighborsInResponse.newBuilder()
                            .addAllNeighbors(page.values()).setPage(page.response()).build();
                }
            });
        }

        @Override
        public void listGraphs(Rocia.ListGraphsRequest request, StreamObserver<Rocia.ListGraphsResponse> out) {
            handle("ListGraphs", request, out, r -> {
                synchronized (nodes) {
                    TreeMap<String, String> names = new TreeMap<>();
                    nodes.forEach((key, graphNodes) -> {
                        String prefix = r.getTenantId() + "/";
                        if (key.startsWith(prefix) && !graphNodes.isEmpty()) {
                            names.put(key.substring(prefix.length()), key);
                        }
                    });
                    Page<String> page = paginate(names, r.getPage());
                    return Rocia.ListGraphsResponse.newBuilder()
                            .addAllGraphs(page.keys()).setPage(page.response()).build();
                }
            });
        }

        @Override
        public void listNodes(Rocia.ListNodesRequest request, StreamObserver<Rocia.ListNodesResponse> out) {
            handle("ListNodes", request, out, r -> {
                synchronized (nodes) {
                    Page<ByteString> page = paginate(nodesOf(r.getTenantId(), r.getGraph()), r.getPage());
                    return Rocia.ListNodesResponse.newBuilder()
                            .addAllNodeIds(page.keys()).setPage(page.response()).build();
                }
            });
        }
    }

    final class Files extends FileServiceGrpc.FileServiceImplBase {
        private TreeMap<String, StoredFile> bucket(String tenant, String bucket) {
            return files.computeIfAbsent(scope(tenant, bucket), k -> new TreeMap<>());
        }

        @Override
        public StreamObserver<Rocia.UploadRequest> upload(StreamObserver<Empty> out) {
            String header = AUTH_HEADER.get();
            List<Rocia.UploadRequest> messages = new ArrayList<>();
            uploadStreams.add(messages);
            return new StreamObserver<>() {
                private boolean failed;

                @Override
                public void onNext(Rocia.UploadRequest message) {
                    if (failed) {
                        return;
                    }
                    synchronized (messages) {
                        messages.add(message);
                    }
                    if (messages.size() == 1) {
                        recorded.add(new Recorded("Upload", header, message));
                        Set<String> accepted = acceptedHeaders;
                        if (accepted != null && (header == null || !accepted.contains(header))) {
                            reject(error(Status.UNAUTHENTICATED.withDescription("invalid token"), "unauthenticated"));
                            return;
                        }
                        ConcurrentLinkedDeque<Status> queue = failures.get("Upload");
                        Status scripted = queue == null ? null : queue.poll();
                        if (scripted != null) {
                            reject(error(scripted, scripted.getCode().name().toLowerCase()));
                            return;
                        }
                        if (message.getChecksum().size() != 32) {
                            reject(error(Status.INVALID_ARGUMENT.withDescription("checksum must be 32 bytes (sha256)"),
                                    "invalid_argument"));
                            return;
                        }
                    }
                    if (message.getChunk().size() > 1024 * 1024) {
                        reject(error(Status.INVALID_ARGUMENT.withDescription("chunk exceeds 1 MiB"), "invalid_argument"));
                    }
                }

                private void reject(StatusRuntimeException e) {
                    failed = true;
                    out.onError(e);
                }

                @Override
                public void onError(Throwable t) {
                    // Cancelled by the client: nothing is committed.
                    failed = true;
                }

                @Override
                public void onCompleted() {
                    if (failed) {
                        return;
                    }
                    Rocia.UploadRequest first = messages.get(0);
                    ByteString.Output data = ByteString.newOutput();
                    for (Rocia.UploadRequest message : messages) {
                        try {
                            message.getChunk().writeTo(data);
                        } catch (IOException e) {
                            throw new IllegalStateException(e);
                        }
                    }
                    byte[] bytes = data.toByteString().toByteArray();
                    if (bytes.length != first.getSizeBytes()) {
                        out.onError(error(Status.INVALID_ARGUMENT.withDescription(
                                "size_bytes does not match uploaded data"), "invalid_argument"));
                        return;
                    }
                    synchronized (files) {
                        TreeMap<String, StoredFile> bucket = bucket(first.getTenantId(), first.getBucket());
                        StoredFile previous = bucket.get(first.getFileId());
                        String now = "2026-12-02T10:00:00Z";
                        String created = !first.getCreatedAt().isEmpty() ? first.getCreatedAt()
                                : previous != null ? previous.createdAt() : now;
                        String updated = !first.getUpdatedAt().isEmpty() ? first.getUpdatedAt() : now;
                        bucket.put(first.getFileId(), new StoredFile(bytes, first.getContentType(),
                                first.getChecksum().toByteArray(), created, updated));
                        tenants.add(first.getTenantId());
                    }
                    out.onNext(Empty.getDefaultInstance());
                    out.onCompleted();
                }
            };
        }

        @Override
        public void download(Rocia.DownloadRequest request, StreamObserver<Rocia.DownloadResponse> out) {
            String header = AUTH_HEADER.get();
            recorded.add(new Recorded("Download", header, request));
            Set<String> accepted = acceptedHeaders;
            if (accepted != null && (header == null || !accepted.contains(header))) {
                out.onError(error(Status.UNAUTHENTICATED.withDescription("invalid token"), "unauthenticated"));
                return;
            }
            ConcurrentLinkedDeque<Status> queue = failures.get("Download");
            Status scripted = queue == null ? null : queue.poll();
            if (scripted != null) {
                out.onError(error(scripted, scripted.getCode().name().toLowerCase()));
                return;
            }
            StoredFile file;
            synchronized (files) {
                file = bucket(request.getTenantId(), request.getBucket()).get(request.getFileId());
            }
            if (file == null) {
                out.onError(error(Status.NOT_FOUND.withDescription("file not found"), "not_found"));
                return;
            }
            byte[] data = tamperedDownloads.getOrDefault(request.getFileId(), file.data());
            for (int start = 0; start < data.length; start += 1024 * 1024) {
                int end = Math.min(data.length, start + 1024 * 1024);
                out.onNext(Rocia.DownloadResponse.newBuilder()
                        .setChunk(ByteString.copyFrom(data, start, end - start)).build());
            }
            out.onCompleted();
        }

        @Override
        public void stat(Rocia.StatRequest request, StreamObserver<Rocia.StatResponse> out) {
            handle("Stat", request, out, r -> {
                synchronized (files) {
                    StoredFile file = bucket(r.getTenantId(), r.getBucket()).get(r.getFileId());
                    if (file == null) {
                        throw error(Status.NOT_FOUND.withDescription("file not found"), "not_found");
                    }
                    return Rocia.StatResponse.newBuilder()
                            .setSizeBytes(file.data().length)
                            .setContentType(file.contentType())
                            .setChecksum(ByteString.copyFrom(file.checksum()))
                            .setCreatedAt(file.createdAt())
                            .setUpdatedAt(file.updatedAt())
                            .build();
                }
            });
        }

        @Override
        public void delete(Rocia.DeleteRequest request, StreamObserver<Empty> out) {
            handle("Delete", request, out, r -> {
                synchronized (files) {
                    bucket(r.getTenantId(), r.getBucket()).remove(r.getFileId());
                }
                return Empty.getDefaultInstance();
            });
        }

        @Override
        public void listBuckets(Rocia.ListBucketsRequest request, StreamObserver<Rocia.ListBucketsResponse> out) {
            handle("ListBuckets", request, out, r -> {
                synchronized (files) {
                    TreeMap<String, String> names = new TreeMap<>();
                    files.forEach((key, bucket) -> {
                        String prefix = r.getTenantId() + "/";
                        if (key.startsWith(prefix) && !bucket.isEmpty()) {
                            names.put(key.substring(prefix.length()), key);
                        }
                    });
                    Page<String> page = paginate(names, r.getPage());
                    return Rocia.ListBucketsResponse.newBuilder()
                            .addAllBuckets(page.keys()).setPage(page.response()).build();
                }
            });
        }

        @Override
        public void listFiles(Rocia.ListFilesRequest request, StreamObserver<Rocia.ListFilesResponse> out) {
            handle("ListFiles", request, out, r -> {
                synchronized (files) {
                    Page<StoredFile> page = paginate(bucket(r.getTenantId(), r.getBucket()), r.getPage());
                    return Rocia.ListFilesResponse.newBuilder()
                            .addAllFileIds(page.keys()).setPage(page.response()).build();
                }
            });
        }
    }

    final class Tenants extends TenantServiceGrpc.TenantServiceImplBase {
        @Override
        public void listTenants(Rocia.ListTenantsRequest request, StreamObserver<Rocia.ListTenantsResponse> out) {
            handle("ListTenants", request, out, r -> {
                TreeMap<String, String> sorted = new TreeMap<>();
                for (String tenant : tenants) {
                    sorted.put(tenant, tenant);
                }
                Page<String> page = paginate(sorted, r.getPage());
                return Rocia.ListTenantsResponse.newBuilder()
                        .addAllTenantIds(page.keys()).setPage(page.response()).build();
            });
        }
    }

    static <T> List<T> flatten(Collection<List<T>> lists) {
        List<T> all = new ArrayList<>();
        lists.forEach(all::addAll);
        return all;
    }
}
