package io.rociadb.sdk;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientInterceptors;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import rocia.v1.DocumentServiceGrpc;
import rocia.v1.FileServiceGrpc;
import rocia.v1.GraphServiceGrpc;
import rocia.v1.Rocia;
import rocia.v1.Rocia.UploadRequest;
import rocia.v1.TenantServiceGrpc;

/**
 * The RociaDB client: the 23 RPCs of the documents, graph, files and tenants services, plus the
 * helpers built on them. Build one with {@link RociaDbBuilder}.
 *
 * <p>Every operation returns a {@link CompletableFuture} at once and runs on a virtual thread;
 * failures complete it exceptionally with a {@link RociaDbException}. Cancelling a returned future
 * cancels the gRPC call behind it. The client is thread-safe: share one instance, and
 * {@link #close()} it once to release the connection and stop the token refresh.
 *
 * <p>Conventions shared by every method: {@code tenantId} comes first; optional parameters travel
 * in an options value passed last; paginated reads take {@code Integer limit} ({@code null} sends
 * 20, zero or less fails with a {@code VALIDATION} error) then {@code String cursor}
 * ({@code null} for the first page). Payloads are any value Jackson can serialize, and reads decode
 * into the {@link Class} you pass — {@code JsonNode.class} when the shape is not known.
 */
public final class RociaDbClient implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger("io.rociadb.sdk");
    static final ExecutorService VIRTUAL_THREADS = Executors.newVirtualThreadPerTaskExecutor();
    static final int DEFAULT_PAGE_SIZE = 20;
    static final int NEIGHBOR_PAGE_SIZE = 50;
    static final int CONCURRENT_REQUESTS = 10;
    static final int UPLOAD_CHUNK_BYTES = 1024 * 1024;
    static final int CHECKSUM_BYTES = 32;
    static final int VERIFIED_BUFFER_CAP = 64 * 1024 * 1024;
    static final Duration STREAMING_TOKEN_REFRESH_MARGIN = Duration.ofSeconds(5);
    static final String DEFAULT_CONTENT_TYPE = "application/octet-stream";

    private final Channel channel;
    private final ManagedChannel ownedChannel;
    private final TokenManager tokens;
    private final AutoCloseable refresh;
    private final Duration requestTimeout;
    private final Integer perCallMaxInbound;
    private final long maxFileBytes;
    private final String host;
    private volatile boolean closed;

    RociaDbClient(
            Channel channel,
            ManagedChannel ownedChannel,
            TokenManager tokens,
            AutoCloseable refresh,
            Duration requestTimeout,
            Integer perCallMaxInbound,
            long maxFileBytes,
            String host) {
        this.channel = tokens == null ? channel : ClientInterceptors.intercept(channel, tokens.interceptor());
        this.ownedChannel = ownedChannel;
        this.tokens = tokens;
        this.refresh = refresh;
        this.requestTimeout = requestTimeout;
        this.perCallMaxInbound = perCallMaxInbound;
        this.maxFileBytes = maxFileBytes;
        this.host = host;
    }

    // =====================================================================================
    // Shared machinery
    // =====================================================================================

    @FunctionalInterface
    interface Body<T> {
        T run() throws Exception;
    }

    /** Runs {@code body} on a virtual thread; cancelling the future cancels its gRPC calls. */
    private <T> CompletableFuture<T> async(Body<T> body) {
        CompletableFuture<T> result = new CompletableFuture<>();
        Context.CancellableContext context = Context.current().withCancellation();
        try {
            VIRTUAL_THREADS.execute(() -> context.run(() -> {
                try {
                    result.complete(body.run());
                } catch (Throwable error) {
                    result.completeExceptionally(normalize(error));
                }
            }));
        } catch (RejectedExecutionException e) {
            result.completeExceptionally(e);
        }
        result.whenComplete((value, error) -> {
            if (result.isCancelled()) {
                context.cancel(new CancellationException("cancelled by the caller"));
            }
        });
        return result;
    }

    private static Throwable normalize(Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return normalize(error.getCause());
        }
        if (error instanceof StatusRuntimeException grpc) {
            return RociaDbException.status("call", grpc);
        }
        if (error instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return RociaDbException.status("call", Status.CANCELLED.withDescription("interrupted"), null);
        }
        return error;
    }

    private CallOptions streamOptions() {
        CallOptions options = CallOptions.DEFAULT;
        if (perCallMaxInbound != null) {
            options = options.withMaxInboundMessageSize(perCallMaxInbound);
        }
        return options;
    }

    private CallOptions unaryOptions() {
        CallOptions options = streamOptions();
        if (requestTimeout != null) {
            options = options.withDeadlineAfter(requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
        }
        return options;
    }

    private static void debug(Supplier<String> message) {
        LOG.log(System.Logger.Level.DEBUG, message);
    }

    /**
     * Every unary RPC goes through here: the per-attempt deadline, one refresh-and-retry on
     * {@code UNAUTHENTICATED}, and the mapping of a failed status to a {@code STATUS} error.
     */
    private <Q, R> R unary(String operation, MethodDescriptor<Q, R> method, Q request) {
        try {
            return ClientCalls.blockingUnaryCall(channel, method, unaryOptions(), request);
        } catch (StatusRuntimeException first) {
            if (tokens != null && first.getStatus().getCode() == Status.Code.UNAUTHENTICATED && refreshForReplay()) {
                try {
                    return ClientCalls.blockingUnaryCall(channel, method, unaryOptions(), request);
                } catch (StatusRuntimeException second) {
                    throw RociaDbException.status(operation, second);
                }
            }
            throw RociaDbException.status(operation, first);
        }
    }

    /** One coalesced refresh before a replay; a failure is logged and means "do not replay". */
    private boolean refreshForReplay() {
        try {
            tokens.refreshNow().join();
            return true;
        } catch (CompletionException | CancellationException e) {
            LOG.log(System.Logger.Level.WARNING,
                    "token refresh after an UNAUTHENTICATED response failed; returning the original error: "
                            + RociaDbException.unwrap(e).map(Throwable::getMessage).orElse("unknown error"));
            return false;
        }
    }

    /** Refresh before a streaming call when under five seconds of lifetime are left. */
    private void refreshBeforeStream() {
        if (tokens == null) {
            return;
        }
        try {
            tokens.ensureFresh(STREAMING_TOKEN_REFRESH_MARGIN).join();
        } catch (CompletionException | CancellationException e) {
            LOG.log(System.Logger.Level.WARNING,
                    "pre-flight token refresh before a streaming call failed; going ahead with the cached token: "
                            + RociaDbException.unwrap(e).map(Throwable::getMessage).orElse("unknown error"));
        }
    }

    static Rocia.PageRequest page(Integer limit, String cursor) {
        int size = limit == null ? DEFAULT_PAGE_SIZE : limit;
        if (size <= 0) {
            throw RociaDbException.validation("page limit must be greater than zero");
        }
        return Rocia.PageRequest.newBuilder().setLimit(size).setCursor(cursor == null ? "" : cursor).build();
    }

    static Optional<String> nextCursor(Rocia.PageResponse page) {
        String next = page.getNextCursor();
        return next.isEmpty() ? Optional.empty() : Optional.of(next);
    }

    private static <T> List<T> decodeItems(String context, List<ByteString> payloads, Class<T> type) {
        List<T> items = new ArrayList<>(payloads.size());
        for (int i = 0; i < payloads.size(); i++) {
            try {
                items.add(Json.MAPPER.readValue(payloads.get(i).toByteArray(), type));
            } catch (IOException | RuntimeException e) {
                throw RociaDbException.decode(context, "item " + i + ": " + Json.messageOf(e), e);
            }
        }
        return items;
    }

    @FunctionalInterface
    private interface Call<I, R> {
        R apply(I item) throws Exception;
    }

    /**
     * Runs {@code call} over {@code items} with at most {@link #CONCURRENT_REQUESTS} calls in
     * flight. Items sharing a {@code groupKey} run strictly one after another, in order; with a
     * {@code null} key every item is its own group. Stops at the first error, cancelling the
     * calls in flight, and returns the results in the items' order.
     */
    private <I, R> List<R> boundedFanOut(List<I> items, Function<I, String> groupKey, Call<I, R> call)
            throws InterruptedException {
        if (items.isEmpty()) {
            return List.of();
        }
        Map<String, List<Integer>> groups = new LinkedHashMap<>();
        for (int i = 0; i < items.size(); i++) {
            String key = groupKey == null ? Integer.toString(i) : groupKey.apply(items.get(i));
            groups.computeIfAbsent(key, k -> new ArrayList<>()).add(i);
        }
        Object[] results = new Object[items.size()];
        Semaphore permits = new Semaphore(CONCURRENT_REQUESTS, true);
        AtomicReference<Throwable> firstError = new AtomicReference<>();
        Context.CancellableContext batch = Context.current().withCancellation();
        CountDownLatch done = new CountDownLatch(groups.size());
        try {
            for (List<Integer> group : groups.values()) {
                VIRTUAL_THREADS.execute(batch.wrap(() -> {
                    try {
                        for (int index : group) {
                            if (firstError.get() != null) {
                                break;
                            }
                            permits.acquire();
                            try {
                                if (firstError.get() != null) {
                                    break;
                                }
                                results[index] = call.apply(items.get(index));
                            } finally {
                                permits.release();
                            }
                        }
                    } catch (Throwable error) {
                        if (firstError.compareAndSet(null, error)) {
                            batch.cancel(null);
                        }
                    } finally {
                        done.countDown();
                    }
                }));
            }
            done.await();
        } finally {
            batch.cancel(null);
        }
        Throwable error = firstError.get();
        if (error != null) {
            Throwable normalized = normalize(error);
            if (normalized instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new CompletionException(normalized);
        }
        List<R> ordered = new ArrayList<>(results.length);
        for (Object result : results) {
            @SuppressWarnings("unchecked")
            R typed = (R) result;
            ordered.add(typed);
        }
        return ordered;
    }

    private static String newId(String prefix) {
        return prefix + UUID.randomUUID();
    }

    // =====================================================================================
    // Documents
    // =====================================================================================

    /**
     * Writes a document ({@code PutDoc}), and optionally binds a graph node to it.
     *
     * <p>A <strong>complete replacement, not a merge</strong>: {@code value} becomes the
     * document's entire body. With {@link DocumentWriteOptions#withNodeBinding} the call also
     * upserts the node {@code "{label}:{id}"} ({@code PutNode}) under the same idempotency key.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param id the document id
     * @param value the body, serialized to JSON (at most the server's {@code limits.max_doc_bytes},
     *     2 MiB by default)
     * @param options the idempotency key and node binding
     * @return a future completed once written
     */
    public CompletableFuture<Void> putDocument(
            String tenantId, String collection, String id, Object value, DocumentWriteOptions options) {
        Objects.requireNonNull(options, "options");
        return async(() -> {
            ByteString json = Json.encode("document", value);
            String requestId = options.requestId().orElseGet(() -> newId("put_document:" + collection + ":"));
            debug(() -> "put_document tenant_id=" + tenantId + " collection=" + collection + " id=" + id);
            unary("put_document", DocumentServiceGrpc.getPutDocMethod(), Rocia.PutDocRequest.newBuilder()
                    .setTenantId(tenantId)
                    .setCollection(collection)
                    .setId(id)
                    .setJson(json)
                    .setRequestId(requestId)
                    .build());
            if (options.nodeBinding().isPresent()) {
                NodeBinding binding = options.nodeBinding().get();
                ObjectNode properties = Json.object().put("collection", collection).put("id", id);
                String nodeId = binding.label() + ":" + id;
                debug(() -> "put_node tenant_id=" + tenantId + " graph=" + binding.graph() + " node_id=" + nodeId);
                unary("put_node", GraphServiceGrpc.getPutNodeMethod(), Rocia.PutNodeRequest.newBuilder()
                        .setTenantId(tenantId)
                        .setGraph(binding.graph())
                        .setNodeId(nodeId)
                        .setJson(Json.encode("node binding", properties))
                        .setRequestId(requestId)
                        .build());
            }
            return null;
        });
    }

    /**
     * Reads a document ({@code GetDoc}). An unknown id is {@code NOT_FOUND}.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param id the document id
     * @param type what to decode the body into
     * @param <T> the decoded type
     * @return the decoded document
     */
    public <T> CompletableFuture<T> getDocument(String tenantId, String collection, String id, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            debug(() -> "get_document tenant_id=" + tenantId + " collection=" + collection + " id=" + id);
            Rocia.GetDocResponse response = unary("get_document", DocumentServiceGrpc.getGetDocMethod(),
                    Rocia.GetDocRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setCollection(collection)
                            .setId(id)
                            .build());
            return Json.decode("document", response.getJson(), type);
        });
    }

    /**
     * Deletes a document ({@code DeleteDoc}). <strong>Idempotent</strong>: deleting an absent id
     * succeeds, so a wrong id is not reported.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param id the document id
     * @param options the idempotency key
     * @return a future completed once deleted
     */
    public CompletableFuture<Void> deleteDocument(
            String tenantId, String collection, String id, WriteOptions options) {
        Objects.requireNonNull(options, "options");
        return async(() -> {
            String requestId = options.requestId().orElseGet(() -> newId("delete_document:" + collection + ":"));
            debug(() -> "delete_document tenant_id=" + tenantId + " collection=" + collection + " id=" + id);
            unary("delete_document", DocumentServiceGrpc.getDeleteDocMethod(), Rocia.DeleteDocRequest.newBuilder()
                    .setTenantId(tenantId)
                    .setCollection(collection)
                    .setId(id)
                    .setRequestId(requestId)
                    .build());
            return null;
        });
    }

    /**
     * Lists the documents of a collection ({@code ListDoc}). {@code totalCount} is free here.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param type what to decode each document into
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @param <T> the decoded type
     * @return one page of documents
     */
    public <T> CompletableFuture<DocumentPage<T>> listDocuments(
            String tenantId, String collection, Class<T> type, Integer limit, String cursor) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_documents tenant_id=" + tenantId + " collection=" + collection + " limit="
                    + page.getLimit());
            Rocia.ListDocResponse response = unary("list_documents", DocumentServiceGrpc.getListDocMethod(),
                    Rocia.ListDocRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setCollection(collection)
                            .setPage(page)
                            .build());
            return new DocumentPage<>(decodeItems("document", response.getJsonList(), type),
                    nextCursor(response.getPage()), response.getTotalCount(), response.getIdsList());
        });
    }

    /**
     * Finds the documents whose {@code field} equals {@code value} exactly ({@code FindByField}).
     * The value must serialize to a JSON scalar; an object or an array is {@code INVALID_ARGUMENT}.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param field the indexed field
     * @param value the value searched for, serialized to JSON
     * @param type what to decode each document into
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @param <T> the decoded type
     * @return one page of matching documents
     */
    public <T> CompletableFuture<DocumentPage<T>> searchDocuments(
            String tenantId, String collection, String field, Object value, Class<T> type, Integer limit,
            String cursor) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            ByteString json = Json.encode("search value", value);
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "search_documents tenant_id=" + tenantId + " collection=" + collection + " field=" + field
                    + " limit=" + page.getLimit());
            Rocia.FindByFieldResponse response = unary("search_documents",
                    DocumentServiceGrpc.getFindByFieldMethod(), Rocia.FindByFieldRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setCollection(collection)
                            .setField(field)
                            .setValueJson(json)
                            .setPage(page)
                            .build());
            return new DocumentPage<>(decodeItems("document", response.getJsonList(), type),
                    nextCursor(response.getPage()), response.getTotalCount(), response.getIdsList());
        });
    }

    /**
     * Queries documents with filters combined by AND, and sort keys ({@code QueryDoc}).
     * {@code totalCount} is expensive here: the server counts the whole candidate set on every
     * call.
     *
     * @param tenantId the tenant
     * @param collection the collection
     * @param filters the filters, AND-combined
     * @param sort the sort keys, tie-broken by document id
     * @param type what to decode each document into
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @param <T> the decoded type
     * @return one page of matching documents, in sort order
     */
    public <T> CompletableFuture<DocumentPage<T>> queryDocuments(
            String tenantId, String collection, List<DocumentQueryFilter> filters, List<DocumentQuerySort> sort,
            Class<T> type, Integer limit, String cursor) {
        Objects.requireNonNull(filters, "filters");
        Objects.requireNonNull(sort, "sort");
        Objects.requireNonNull(type, "type");
        return async(() -> {
            Rocia.QueryDocRequest.Builder request = Rocia.QueryDocRequest.newBuilder()
                    .setTenantId(tenantId)
                    .setCollection(collection);
            for (DocumentQueryFilter filter : filters) {
                Rocia.QueryFilter.Builder wire = Rocia.QueryFilter.newBuilder()
                        .setField(filter.field())
                        .setOperator(switch (filter.operator()) {
                            case EQ -> Rocia.QueryOperator.QUERY_OPERATOR_EQ;
                            case IN -> Rocia.QueryOperator.QUERY_OPERATOR_IN;
                            case CONTAINS -> Rocia.QueryOperator.QUERY_OPERATOR_CONTAINS;
                        });
                for (Object value : filter.values()) {
                    wire.addValuesJson(Json.encode("query filter value", value));
                }
                request.addFilters(wire);
            }
            for (DocumentQuerySort key : sort) {
                request.addSort(Rocia.QuerySort.newBuilder()
                        .setField(key.field())
                        .setDirection(key.direction() == DocumentQuerySortDirection.ASC
                                ? Rocia.SortDirection.SORT_DIRECTION_ASC
                                : Rocia.SortDirection.SORT_DIRECTION_DESC));
            }
            Rocia.PageRequest page = page(limit, cursor);
            request.setPage(page);
            debug(() -> "query_documents tenant_id=" + tenantId + " collection=" + collection + " filters="
                    + filters.size() + " limit=" + page.getLimit());
            Rocia.QueryDocResponse response =
                    unary("query_documents", DocumentServiceGrpc.getQueryDocMethod(), request.build());
            return new DocumentPage<>(decodeItems("document", response.getJsonList(), type),
                    nextCursor(response.getPage()), response.getTotalCount(), response.getIdsList());
        });
    }

    /**
     * Lists the collections holding at least one document ({@code ListCollections}), each with
     * its maintained, free-to-read document count.
     *
     * @param tenantId the tenant
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of collections
     */
    public CompletableFuture<Page<CollectionInfo>> listCollections(String tenantId, Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_collections tenant_id=" + tenantId + " limit=" + page.getLimit());
            Rocia.ListCollectionsResponse response = unary("list_collections",
                    DocumentServiceGrpc.getListCollectionsMethod(), Rocia.ListCollectionsRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setPage(page)
                            .build());
            List<CollectionInfo> items = new ArrayList<>();
            for (Rocia.CollectionInfo info : response.getCollectionsList()) {
                items.add(new CollectionInfo(info.getCollection(), info.getCount()));
            }
            return new Page<>(items, nextCursor(response.getPage()));
        });
    }

    // =====================================================================================
    // Graph
    // =====================================================================================

    private static Rocia.PutNodeRequest putNodeRequest(String tenantId, String graph, NodeInput node) {
        return Rocia.PutNodeRequest.newBuilder()
                .setTenantId(tenantId)
                .setGraph(graph)
                .setNodeId(node.nodeId())
                .setJson(Json.encode("node", node.value()))
                .setRequestId(node.requestId().orElseGet(() -> newId("put_node:")))
                .build();
    }

    private static Rocia.AddEdgeRequest addEdgeRequest(String tenantId, String graph, EdgeInput edge) {
        return Rocia.AddEdgeRequest.newBuilder()
                .setTenantId(tenantId)
                .setGraph(graph)
                .setEdgeId(edge.edgeId())
                .setFrom(edge.from())
                .setTo(edge.to())
                .setLabel(edge.label())
                .setJson(Json.encode("edge", edge.value()))
                .setRequestId(edge.requestId().orElseGet(() -> newId("add_edge:")))
                .build();
    }

    /**
     * Writes a node ({@code PutNode}), replacing its properties outright. {@code nodeId} is the
     * complete id; the payload must be a JSON object.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the complete node id
     * @param value the properties, serialized to a JSON object
     * @param options the idempotency key
     * @return a future completed once written
     */
    public CompletableFuture<Void> putNode(
            String tenantId, String graph, String nodeId, Object value, WriteOptions options) {
        Objects.requireNonNull(options, "options");
        return async(() -> {
            NodeInput node = NodeInput.of(nodeId, value);
            if (options.requestId().isPresent()) {
                node = node.withRequestId(options.requestId().get());
            }
            Rocia.PutNodeRequest request = putNodeRequest(tenantId, graph, node);
            debug(() -> "put_node tenant_id=" + tenantId + " graph=" + graph + " node_id=" + nodeId);
            unary("put_node", GraphServiceGrpc.getPutNodeMethod(), request);
            return null;
        });
    }

    /**
     * Writes a batch of nodes, at most 10 calls in flight. Items sharing a node id are sent one
     * after another, in order, so the last one wins; duplicates are not merged.
     *
     * <p><strong>Not atomic, and stops at the first error</strong>, cancelling the calls in flight;
     * the error does not say which items had succeeded. Replay the same batch with the same
     * idempotency keys to resume: set them with {@link NodeInput#withRequestId}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodes the nodes, in order
     * @return a future completed once every node is written
     */
    public CompletableFuture<Void> putNodes(String tenantId, String graph, List<NodeInput> nodes) {
        List<NodeInput> items = List.copyOf(Objects.requireNonNull(nodes, "nodes"));
        return async(() -> {
            List<Rocia.PutNodeRequest> requests = new ArrayList<>(items.size());
            for (NodeInput node : items) {
                requests.add(putNodeRequest(tenantId, graph, node));
            }
            debug(() -> "put_nodes tenant_id=" + tenantId + " graph=" + graph + " count=" + requests.size());
            boundedFanOut(requests, Rocia.PutNodeRequest::getNodeId,
                    request -> unary("put_node", GraphServiceGrpc.getPutNodeMethod(), request));
            return null;
        });
    }

    /**
     * Reads a node's properties ({@code GetNode}). An unknown id is {@code NOT_FOUND}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the complete node id
     * @param type what to decode the properties into
     * @param <T> the decoded type
     * @return the decoded properties
     */
    public <T> CompletableFuture<T> getNode(String tenantId, String graph, String nodeId, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return async(() -> fetchNode(tenantId, graph, nodeId, type));
    }

    private <T> T fetchNode(String tenantId, String graph, String nodeId, Class<T> type) {
        debug(() -> "get_node tenant_id=" + tenantId + " graph=" + graph + " node_id=" + nodeId);
        Rocia.GetNodeResponse response = unary("get_node", GraphServiceGrpc.getGetNodeMethod(),
                Rocia.GetNodeRequest.newBuilder()
                        .setTenantId(tenantId)
                        .setGraph(graph)
                        .setNodeId(nodeId)
                        .build());
        return Json.decode("node", response.getJson(), type);
    }

    /**
     * Writes an edge ({@code AddEdge}). Both endpoints must exist ({@code NOT_FOUND} otherwise);
     * a second edge over a taken {@code (from, label, to)} is {@code ALREADY_EXISTS}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param edge the edge
     * @return a future completed once written
     */
    public CompletableFuture<Void> addEdge(String tenantId, String graph, EdgeInput edge) {
        Objects.requireNonNull(edge, "edge");
        return async(() -> {
            Rocia.AddEdgeRequest request = addEdgeRequest(tenantId, graph, edge);
            debug(() -> "add_edge tenant_id=" + tenantId + " graph=" + graph + " edge_id=" + edge.edgeId());
            unary("add_edge", GraphServiceGrpc.getAddEdgeMethod(), request);
            return null;
        });
    }

    /**
     * Writes a batch of edges, with the same rules as {@link #putNodes}: at most 10 in flight,
     * items sharing an edge id in order, not atomic, stops at the first error.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param edges the edges, in order
     * @return a future completed once every edge is written
     */
    public CompletableFuture<Void> addEdges(String tenantId, String graph, List<EdgeInput> edges) {
        List<EdgeInput> items = List.copyOf(Objects.requireNonNull(edges, "edges"));
        return async(() -> {
            List<Rocia.AddEdgeRequest> requests = new ArrayList<>(items.size());
            for (EdgeInput edge : items) {
                requests.add(addEdgeRequest(tenantId, graph, edge));
            }
            debug(() -> "add_edges tenant_id=" + tenantId + " graph=" + graph + " count=" + requests.size());
            boundedFanOut(requests, Rocia.AddEdgeRequest::getEdgeId,
                    request -> unary("add_edge", GraphServiceGrpc.getAddEdgeMethod(), request));
            return null;
        });
    }

    /**
     * Reads an edge, endpoints, label and properties ({@code GetEdge}) — the only read that
     * returns an edge's properties. An unknown id is {@code NOT_FOUND}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param edgeId the edge id
     * @param type what to decode the properties into
     * @param <T> the decoded type
     * @return the edge
     */
    public <T> CompletableFuture<Edge<T>> getEdge(String tenantId, String graph, String edgeId, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            debug(() -> "get_edge tenant_id=" + tenantId + " graph=" + graph + " edge_id=" + edgeId);
            Rocia.GetEdgeResponse response = unary("get_edge", GraphServiceGrpc.getGetEdgeMethod(),
                    Rocia.GetEdgeRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setGraph(graph)
                            .setEdgeId(edgeId)
                            .build());
            return new Edge<>(edgeId, response.getFrom(), response.getTo(), response.getLabel(),
                    Json.decode("edge", response.getJson(), type));
        });
    }

    /**
     * Deletes an edge ({@code DeleteEdge}). <strong>Idempotent</strong>: deleting an absent edge
     * succeeds.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param edgeId the edge id
     * @param options the idempotency key
     * @return a future completed once deleted
     */
    public CompletableFuture<Void> deleteEdge(String tenantId, String graph, String edgeId, WriteOptions options) {
        Objects.requireNonNull(options, "options");
        return async(() -> {
            String requestId = options.requestId().orElseGet(() -> newId("delete_edge:"));
            debug(() -> "delete_edge tenant_id=" + tenantId + " graph=" + graph + " edge_id=" + edgeId);
            unary("delete_edge", GraphServiceGrpc.getDeleteEdgeMethod(), Rocia.DeleteEdgeRequest.newBuilder()
                    .setTenantId(tenantId)
                    .setGraph(graph)
                    .setEdgeId(edgeId)
                    .setRequestId(requestId)
                    .build());
            return null;
        });
    }

    private Page<Neighbor> neighborsPage(
            String operation, boolean outgoing, String tenantId, String graph, String nodeId, String label,
            Integer limit, String cursor) {
        Rocia.PageRequest page = page(limit, cursor);
        debug(() -> operation + " tenant_id=" + tenantId + " graph=" + graph + " node_id=" + nodeId + " label="
                + label + " limit=" + page.getLimit());
        List<Rocia.Neighbor> wire;
        Rocia.PageResponse pageResponse;
        if (outgoing) {
            Rocia.NeighborsOutResponse response = unary(operation, GraphServiceGrpc.getNeighborsOutMethod(),
                    Rocia.NeighborsOutRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setGraph(graph)
                            .setFrom(nodeId)
                            .setLabel(label)
                            .setPage(page)
                            .build());
            wire = response.getNeighborsList();
            pageResponse = response.getPage();
        } else {
            Rocia.NeighborsInResponse response = unary(operation, GraphServiceGrpc.getNeighborsInMethod(),
                    Rocia.NeighborsInRequest.newBuilder()
                            .setTenantId(tenantId)
                            .setGraph(graph)
                            .setTo(nodeId)
                            .setLabel(label)
                            .setPage(page)
                            .build());
            wire = response.getNeighborsList();
            pageResponse = response.getPage();
        }
        List<Neighbor> items = new ArrayList<>(wire.size());
        for (Rocia.Neighbor neighbor : wire) {
            items.add(new Neighbor(neighbor.getNodeId(), neighbor.getEdgeId()));
        }
        return new Page<>(items, nextCursor(pageResponse));
    }

    /**
     * One page of the nodes {@code from} points to through edges labelled {@code label}
     * ({@code NeighborsOut}). The cursor is scoped to (tenant, graph, node, label, direction).
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param from the start node
     * @param label the edge label
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of neighbors
     */
    public CompletableFuture<Page<Neighbor>> neighborsOut(
            String tenantId, String graph, String from, String label, Integer limit, String cursor) {
        return async(() -> neighborsPage("neighbors_out", true, tenantId, graph, from, label, limit, cursor));
    }

    /**
     * One page of the nodes pointing to {@code to} through edges labelled {@code label}
     * ({@code NeighborsIn}). Never accepts a cursor from {@link #neighborsOut}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param to the end node
     * @param label the edge label
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of neighbors
     */
    public CompletableFuture<Page<Neighbor>> neighborsIn(
            String tenantId, String graph, String to, String label, Integer limit, String cursor) {
        return async(() -> neighborsPage("neighbors_in", false, tenantId, graph, to, label, limit, cursor));
    }

    /**
     * Lists the graphs holding at least one node ({@code ListGraphs}).
     *
     * @param tenantId the tenant
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of graph names
     */
    public CompletableFuture<Page<String>> listGraphs(String tenantId, Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_graphs tenant_id=" + tenantId + " limit=" + page.getLimit());
            Rocia.ListGraphsResponse response = unary("list_graphs", GraphServiceGrpc.getListGraphsMethod(),
                    Rocia.ListGraphsRequest.newBuilder().setTenantId(tenantId).setPage(page).build());
            return new Page<>(response.getGraphsList(), nextCursor(response.getPage()));
        });
    }

    /**
     * Lists the node ids of a graph ({@code ListNodes}). An unknown graph is an empty page, never
     * an error.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of node ids
     */
    public CompletableFuture<Page<String>> listNodes(String tenantId, String graph, Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_nodes tenant_id=" + tenantId + " graph=" + graph + " limit=" + page.getLimit());
            Rocia.ListNodesResponse response = unary("list_nodes", GraphServiceGrpc.getListNodesMethod(),
                    Rocia.ListNodesRequest.newBuilder().setTenantId(tenantId).setGraph(graph).setPage(page).build());
            return new Page<>(response.getNodeIdsList(), nextCursor(response.getPage()));
        });
    }

    private <T> List<NeighborNode<T>> withNodes(
            String tenantId, String graph, List<Neighbor> neighbors, Class<T> type) throws InterruptedException {
        return boundedFanOut(neighbors, null, neighbor -> new NeighborNode<>(
                neighbor.edgeId(), neighbor.nodeId(), fetchNode(tenantId, graph, neighbor.nodeId(), type)));
    }

    /**
     * One page of outgoing neighbors with their node payloads: one {@code NeighborsOut} for the
     * page, then one {@code GetNode} per neighbor on it (at most 10 in flight, order kept). Fails
     * the whole page with {@code NOT_FOUND} if a neighbor's node is deleted in between.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the start node
     * @param label the edge label
     * @param type what to decode each node into
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @param <T> the decoded type
     * @return one page of neighbors with their payloads
     */
    public <T> CompletableFuture<Page<NeighborNode<T>>> neighborNodesOut(
            String tenantId, String graph, String nodeId, String label, Class<T> type, Integer limit, String cursor) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            Page<Neighbor> page = neighborsPage("neighbors_out", true, tenantId, graph, nodeId, label, limit, cursor);
            return new Page<>(withNodes(tenantId, graph, page.items(), type), page.nextCursor());
        });
    }

    /**
     * One page of incoming neighbors with their node payloads; see {@link #neighborNodesOut}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the end node
     * @param label the edge label
     * @param type what to decode each node into
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @param <T> the decoded type
     * @return one page of neighbors with their payloads
     */
    public <T> CompletableFuture<Page<NeighborNode<T>>> neighborNodesIn(
            String tenantId, String graph, String nodeId, String label, Class<T> type, Integer limit, String cursor) {
        Objects.requireNonNull(type, "type");
        return async(() -> {
            Page<Neighbor> page = neighborsPage("neighbors_in", false, tenantId, graph, nodeId, label, limit, cursor);
            return new Page<>(withNodes(tenantId, graph, page.items(), type), page.nextCursor());
        });
    }

    private <T> List<NeighborNode<T>> allNeighborNodes(
            String operation, boolean outgoing, String tenantId, String graph, String nodeId, String label,
            Class<T> type) throws InterruptedException {
        List<NeighborNode<T>> all = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        String cursor = null;
        while (true) {
            Page<Neighbor> page =
                    neighborsPage(operation, outgoing, tenantId, graph, nodeId, label, NEIGHBOR_PAGE_SIZE, cursor);
            all.addAll(withNodes(tenantId, graph, page.items(), type));
            if (cursor != null) {
                seen.add(cursor);
            }
            Optional<String> next = page.nextCursor();
            if (next.isEmpty() || seen.contains(next.get())) {
                return all;
            }
            cursor = next.get();
        }
    }

    /**
     * Every outgoing neighbor with its node payload, all pages — <strong>unbounded by
     * design</strong>: cost and memory scale with the node's degree. Pages of 50; stops only when
     * the cursor is absent or repeats one already used. Prefer {@link #neighborNodesOut}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the start node
     * @param label the edge label
     * @param type what to decode each node into
     * @param <T> the decoded type
     * @return every neighbor with its payload
     */
    public <T> CompletableFuture<List<NeighborNode<T>>> getOutgoingNeighborNodes(
            String tenantId, String graph, String nodeId, String label, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return async(() -> allNeighborNodes("neighbors_out", true, tenantId, graph, nodeId, label, type));
    }

    /**
     * Every incoming neighbor with its node payload, all pages; see
     * {@link #getOutgoingNeighborNodes}.
     *
     * @param tenantId the tenant
     * @param graph the graph
     * @param nodeId the end node
     * @param label the edge label
     * @param type what to decode each node into
     * @param <T> the decoded type
     * @return every neighbor with its payload
     */
    public <T> CompletableFuture<List<NeighborNode<T>>> getIncomingNeighborNodes(
            String tenantId, String graph, String nodeId, String label, Class<T> type) {
        Objects.requireNonNull(type, "type");
        return async(() -> allNeighborNodes("neighbors_in", false, tenantId, graph, nodeId, label, type));
    }

    // =====================================================================================
    // Files
    // =====================================================================================

    static byte[] sha256(byte[] data) {
        return sha256().digest(data);
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private static void checkChecksum(byte[] checksum) {
        if (checksum.length != CHECKSUM_BYTES) {
            throw RociaDbException.validation(
                    "checksum must be " + CHECKSUM_BYTES + " bytes (sha256), got " + checksum.length);
        }
    }

    private void checkFileSize(long sizeBytes) {
        if (Long.compareUnsigned(sizeBytes, maxFileBytes) > 0) {
            throw RociaDbException.validation("file is " + Long.toUnsignedString(sizeBytes)
                    + " bytes, over the client-side max_file_bytes ceiling of " + maxFileBytes + " bytes");
        }
    }

    private static UploadRequest.Builder uploadHeader(
            String tenantId, String bucket, String fileId, long sizeBytes, String contentType, byte[] checksum,
            String requestId, String createdAt, String updatedAt) {
        return UploadRequest.newBuilder()
                .setTenantId(tenantId)
                .setBucket(bucket)
                .setFileId(fileId)
                .setSizeBytes(sizeBytes)
                .setContentType(contentType)
                .setChecksum(ByteString.copyFrom(checksum))
                .setRequestId(requestId)
                .setCreatedAt(createdAt == null ? "" : createdAt)
                .setUpdatedAt(updatedAt == null ? "" : updatedAt);
    }

    /** Sends every message of {@code requests}, then half-closes; a failing source cancels. */
    private CallEnd sendUpload(Iterator<UploadRequest> requests, String sourceContext) throws InterruptedException {
        UploadCall call = UploadCall.start(channel, streamOptions());
        try {
            while (requests.hasNext()) {
                if (!call.send(requests.next())) {
                    break;
                }
            }
        } catch (InterruptedException e) {
            call.cancel("interrupted", e);
            throw e;
        } catch (RociaDbException e) {
            call.cancel("the upload source failed", e);
            throw e;
        } catch (RuntimeException e) {
            call.cancel("the upload source failed", e);
            throw RociaDbException.io(sourceContext, e);
        }
        return call.finish();
    }

    /**
     * Uploads a file held in memory ({@code Upload}): 1 MiB chunks, the SHA-256 computed unless
     * {@link FileUploadOptions#withChecksum} supplies it, and one automatic replay — same buffer,
     * same idempotency key — after {@code UNAUTHENTICATED}. Re-uploading a file id replaces it,
     * atomically. {@link RociaDbBuilder#requestTimeout} does not apply.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @param data the file's bytes; not copied, so do not modify them until the future completes
     * @param options the content type, checksum, idempotency key and dates
     * @return a future completed once the server has committed the file
     */
    public CompletableFuture<Void> uploadFile(
            String tenantId, String bucket, String fileId, byte[] data, FileUploadOptions options) {
        Objects.requireNonNull(data, "data");
        Objects.requireNonNull(options, "options");
        return async(() -> {
            checkFileSize(data.length);
            byte[] checksum = options.checksumOrNull() != null ? options.checksumOrNull() : sha256(data);
            checkChecksum(checksum);
            String requestId = options.requestId().orElseGet(() -> newId("upload_file:"));
            UploadRequest.Builder header = uploadHeader(tenantId, bucket, fileId, data.length,
                    options.contentType().orElse(DEFAULT_CONTENT_TYPE), checksum, requestId,
                    options.createdAt().orElse(null), options.updatedAt().orElse(null));
            debug(() -> "upload_file tenant_id=" + tenantId + " bucket=" + bucket + " file_id=" + fileId
                    + " size_bytes=" + data.length);
            refreshBeforeStream();
            CallEnd end = sendUpload(chunks(header, data), "the upload buffer");
            if (!end.status().isOk() && end.isUnauthenticated() && tokens != null && refreshForReplay()) {
                end = sendUpload(chunks(header, data), "the upload buffer");
            }
            if (!end.status().isOk()) {
                throw end.toError("upload_file");
            }
            return null;
        });
    }

    /** The upload messages for an in-memory buffer, built lazily: metadata on the first only. */
    private static Iterator<UploadRequest> chunks(UploadRequest.Builder header, byte[] data) {
        int count = data.length == 0 ? 1 : (data.length + UPLOAD_CHUNK_BYTES - 1) / UPLOAD_CHUNK_BYTES;
        return new Iterator<>() {
            private int index;

            @Override
            public boolean hasNext() {
                return index < count;
            }

            @Override
            public UploadRequest next() {
                if (index >= count) {
                    throw new NoSuchElementException();
                }
                int start = index * UPLOAD_CHUNK_BYTES;
                int end = Math.min(start + UPLOAD_CHUNK_BYTES, data.length);
                ByteString chunk = ByteString.copyFrom(data, start, end - start);
                UploadRequest request = index == 0
                        ? header.clone().setChunk(chunk).build()
                        : UploadRequest.newBuilder().setChunk(chunk).build();
                index++;
                return request;
            }
        };
    }

    /**
     * Uploads a file read from a stream ({@code Upload}), for one that does not fit in memory:
     * re-chunked to 1 MiB messages, never holding more than one chunk, and checked against the
     * declared size. Hash the source ahead of time: {@code sizeBytes} and {@code checksum} travel
     * on the first message.
     *
     * <ul>
     *   <li>A read that fails fails the upload with an {@code IO} error (context
     *       {@code "the upload chunk stream"}) — except when every declared byte had already been
     *       read and the size is not zero, where the upload completes and the failure is logged
     *       as a warning.</li>
     *   <li>A source that produces more or fewer bytes than declared fails with a
     *       {@code VALIDATION} error naming both counts.</li>
     *   <li>Either way the call is cancelled, so the server never commits a stream the client
     *       refused, and the client-side error is reported ahead of the server's status.</li>
     *   <li>Not replayed after {@code UNAUTHENTICATED}: the SDK cannot re-read your stream. Call
     *       {@link #refreshAuthToken()} and re-issue with a fresh stream and the same
     *       idempotency key.</li>
     * </ul>
     *
     * <p>The stream is read from the calling virtual thread and is not closed.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @param source the bytes to send
     * @param options the declared size and checksum, content type, idempotency key and dates
     * @return a future completed once the server has committed the file
     */
    public CompletableFuture<Void> uploadFileChunked(
            String tenantId, String bucket, String fileId, InputStream source, FileStreamUploadOptions options) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(options, "options");
        return async(() -> {
            long size = options.sizeBytes();
            checkFileSize(size);
            checkChecksum(options.checksumRaw());
            String requestId = options.requestId().orElseGet(() -> newId("upload_file:"));
            UploadRequest.Builder header = uploadHeader(tenantId, bucket, fileId, size,
                    options.contentType().orElse(DEFAULT_CONTENT_TYPE), options.checksumRaw(), requestId,
                    options.createdAt().orElse(null), options.updatedAt().orElse(null));
            debug(() -> "upload_file_chunked tenant_id=" + tenantId + " bucket=" + bucket + " file_id=" + fileId
                    + " size_bytes=" + Long.toUnsignedString(size));
            refreshBeforeStream();
            UploadCall call = UploadCall.start(channel, streamOptions());
            try {
                streamChunks(call, header, source, size);
            } catch (RociaDbException | InterruptedException e) {
                call.cancel("the upload was refused by the client", e);
                throw e;
            } catch (RuntimeException e) {
                call.cancel("the upload was refused by the client", e);
                throw e;
            }
            CallEnd end = call.finish();
            if (!end.status().isOk()) {
                throw end.toError("upload_file_chunked");
            }
            return null;
        });
    }

    private static void streamChunks(UploadCall call, UploadRequest.Builder header, InputStream source, long size)
            throws InterruptedException {
        long sent = 0;
        boolean first = true;
        byte[] buffer = new byte[(int) Math.min(UPLOAD_CHUNK_BYTES, Math.max(size, 0))];
        while (Long.compareUnsigned(sent, size) < 0) {
            int want = (int) Math.min(UPLOAD_CHUNK_BYTES, size - sent);
            int read;
            try {
                read = source.readNBytes(buffer, 0, want);
            } catch (IOException e) {
                throw RociaDbException.io("the upload chunk stream", e);
            }
            if (read < want) {
                throw RociaDbException.validation("the chunk stream produced " + (sent + read)
                        + " bytes, fewer than the " + Long.toUnsignedString(size) + " declared");
            }
            ByteString chunk = ByteString.copyFrom(buffer, 0, read);
            UploadRequest message = first
                    ? header.clone().setChunk(chunk).build()
                    : UploadRequest.newBuilder().setChunk(chunk).build();
            first = false;
            sent += read;
            if (Long.compareUnsigned(sent, size) == 0) {
                // Read one byte past the declared size before the last message goes out, so an
                // overlong source is refused while nothing has been committed.
                checkExhausted(source, size);
            }
            if (!call.send(message)) {
                return;
            }
        }
        if (first) {
            // A zero-byte file: one metadata-only message, once the source is known to be empty.
            checkExhausted(source, size);
            call.send(header.clone().build());
        }
    }

    private static void checkExhausted(InputStream source, long size) {
        int extra;
        try {
            extra = source.read();
        } catch (IOException e) {
            if (size == 0) {
                throw RociaDbException.io("the upload chunk stream", e);
            }
            LOG.log(System.Logger.Level.WARNING,
                    "the upload chunk stream failed after every declared byte had been read; completing the upload: "
                            + e.getMessage());
            return;
        }
        if (extra != -1) {
            throw RociaDbException.validation("the chunk stream produced more than the "
                    + Long.toUnsignedString(size) + " bytes declared");
        }
    }

    /**
     * Uploads caller-built messages as they are ({@code Upload}) — the raw escape hatch: no
     * re-chunking, no size cap, no checksum, no generated idempotency key. The first message must
     * carry the metadata, every chunk must be at most 1 MiB, and the chunks must add up to
     * {@code size_bytes} exactly. Prefer {@link #uploadFileChunked}.
     *
     * <p>Gets the pre-flight token refresh but no replay. An iterator that throws cancels the
     * call and fails it with an {@code IO} error (context {@code "the upload request stream"}).
     *
     * @param requests the messages, consumed from the calling virtual thread
     * @return a future completed once the server has committed the file
     */
    public CompletableFuture<Void> uploadFileStream(Iterator<UploadRequest> requests) {
        Objects.requireNonNull(requests, "requests");
        return async(() -> {
            debug(() -> "upload_file_stream");
            refreshBeforeStream();
            CallEnd end = sendUpload(requests, "the upload request stream");
            if (!end.status().isOk()) {
                throw end.toError("upload_file_stream");
            }
            return null;
        });
    }

    private DownloadStream openDownload(String operation, String tenantId, String bucket, String fileId)
            throws InterruptedException {
        debug(() -> operation + " tenant_id=" + tenantId + " bucket=" + bucket + " file_id=" + fileId);
        refreshBeforeStream();
        Rocia.DownloadRequest request = Rocia.DownloadRequest.newBuilder()
                .setTenantId(tenantId)
                .setBucket(bucket)
                .setFileId(fileId)
                .build();
        DownloadStream stream = DownloadStream.start(channel, streamOptions(), request, operation);
        CallEnd rejected = stream.awaitOpen();
        if (rejected != null && rejected.isUnauthenticated() && tokens != null && refreshForReplay()) {
            stream = DownloadStream.start(channel, streamOptions(), request, operation);
            rejected = stream.awaitOpen();
        }
        if (rejected != null) {
            throw rejected.toError(operation);
        }
        return stream;
    }

    /**
     * Opens a download ({@code Download}) and returns its chunks as they arrive, unverified. The
     * opening call is replayed once after {@code UNAUTHENTICATED}; a status arriving later ends
     * the stream with an error. Close the stream when done.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @return the open stream
     */
    public CompletableFuture<DownloadStream> downloadFileStream(String tenantId, String bucket, String fileId) {
        return async(() -> openDownload("download_file_stream", tenantId, bucket, fileId));
    }

    /**
     * Downloads a whole file into memory, unverified.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @return the file's bytes
     */
    public CompletableFuture<byte[]> downloadFile(String tenantId, String bucket, String fileId) {
        return async(() -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (DownloadStream stream = openDownload("download_file", tenantId, bucket, fileId)) {
                while (stream.hasNext()) {
                    out.write(stream.next());
                }
            }
            return out.toByteArray();
        });
    }

    @FunctionalInterface
    private interface ChunkSink {
        void accept(byte[] chunk) throws IOException;
    }

    /** Stat, stream, hash and check: the size first, then the digest. */
    private long verifiedDownload(
            String operation, String tenantId, String bucket, String fileId, LongFunction<ChunkSink> sinkForSize)
            throws InterruptedException {
        FileMetadata metadata = stat(tenantId, bucket, fileId);
        long expected = metadata.sizeBytes();
        ChunkSink sink = sinkForSize.apply(expected);
        MessageDigest digest = sha256();
        long received = 0;
        try (DownloadStream stream = openDownload(operation, tenantId, bucket, fileId)) {
            while (stream.hasNext()) {
                byte[] chunk = stream.next();
                received += chunk.length;
                if (Long.compareUnsigned(received, expected) > 0) {
                    throw RociaDbException.sizeMismatch(expected, received);
                }
                digest.update(chunk);
                try {
                    sink.accept(chunk);
                } catch (IOException e) {
                    throw RociaDbException.io("writing the downloaded file", e);
                }
            }
        }
        if (received != expected) {
            throw RociaDbException.sizeMismatch(expected, received);
        }
        byte[] actual = digest.digest();
        byte[] stored = metadata.checksum();
        if (!Arrays.equals(actual, stored)) {
            throw RociaDbException.checksumMismatch(stored, actual);
        }
        return received;
    }

    /**
     * Downloads a whole file into memory and verifies it against {@code statFile}: the size, then
     * the SHA-256. A match proves the bytes are the ones the uploader <em>declared</em> — the
     * server never verified the uploader's digest. Fails with {@code SIZE_MISMATCH} or
     * {@code CHECKSUM_MISMATCH}; the stream is abandoned as soon as it overshoots.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @return the verified bytes
     */
    public CompletableFuture<byte[]> downloadFileVerified(String tenantId, String bucket, String fileId) {
        return async(() -> {
            ByteArrayOutputStream[] out = new ByteArrayOutputStream[1];
            verifiedDownload("download_file", tenantId, bucket, fileId, size -> {
                // Sized from what Stat reported, capped so an absurd size reserves nothing large.
                long initial = Long.compareUnsigned(size, VERIFIED_BUFFER_CAP) > 0 ? VERIFIED_BUFFER_CAP : size;
                out[0] = new ByteArrayOutputStream((int) initial);
                return out[0]::write;
            });
            return out[0].toByteArray();
        });
    }

    /**
     * Downloads a file into {@code target} with the same checks as {@link #downloadFileVerified},
     * holding one chunk in memory at a time. <strong>Verification can only fail at the end</strong>,
     * when {@code target} already holds most or all of the bytes: discarding them is your job, so
     * download to a temporary name and rename on success. A write that fails is an {@code IO}
     * error (context {@code "writing the downloaded file"}). The target is flushed, not closed.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @param target where the bytes are written
     * @return the number of bytes written
     */
    public CompletableFuture<Long> downloadFileVerifiedTo(
            String tenantId, String bucket, String fileId, OutputStream target) {
        Objects.requireNonNull(target, "target");
        return async(() -> {
            long written = verifiedDownload("download_file", tenantId, bucket, fileId, size -> target::write);
            try {
                target.flush();
            } catch (IOException e) {
                throw RociaDbException.io("writing the downloaded file", e);
            }
            return written;
        });
    }

    private FileMetadata stat(String tenantId, String bucket, String fileId) {
        debug(() -> "stat_file tenant_id=" + tenantId + " bucket=" + bucket + " file_id=" + fileId);
        Rocia.StatResponse response = unary("stat_file", FileServiceGrpc.getStatMethod(),
                Rocia.StatRequest.newBuilder().setTenantId(tenantId).setBucket(bucket).setFileId(fileId).build());
        return new FileMetadata(response.getSizeBytes(), response.getContentType(),
                response.getChecksum().toByteArray(), FileTimestamp.of(response.getCreatedAt()),
                FileTimestamp.of(response.getUpdatedAt()));
    }

    /**
     * Reads a file's metadata ({@code Stat}). An upload still in flight is {@code NOT_FOUND}.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @return the metadata of the published version
     */
    public CompletableFuture<FileMetadata> statFile(String tenantId, String bucket, String fileId) {
        return async(() -> stat(tenantId, bucket, fileId));
    }

    /**
     * Deletes a file ({@code Delete}). <strong>Idempotent</strong>: deleting an absent file
     * succeeds. An upload in flight is never deleted.
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param fileId the file id
     * @param options the idempotency key
     * @return a future completed once deleted
     */
    public CompletableFuture<Void> deleteFile(String tenantId, String bucket, String fileId, WriteOptions options) {
        Objects.requireNonNull(options, "options");
        return async(() -> {
            String requestId = options.requestId().orElseGet(() -> newId("delete_file:"));
            debug(() -> "delete_file tenant_id=" + tenantId + " bucket=" + bucket + " file_id=" + fileId);
            unary("delete_file", FileServiceGrpc.getDeleteMethod(), Rocia.DeleteRequest.newBuilder()
                    .setTenantId(tenantId)
                    .setBucket(bucket)
                    .setFileId(fileId)
                    .setRequestId(requestId)
                    .build());
            return null;
        });
    }

    /**
     * Lists the buckets holding at least one file ({@code ListBuckets}).
     *
     * @param tenantId the tenant
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of bucket names
     */
    public CompletableFuture<Page<String>> listBuckets(String tenantId, Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_buckets tenant_id=" + tenantId + " limit=" + page.getLimit());
            Rocia.ListBucketsResponse response = unary("list_buckets", FileServiceGrpc.getListBucketsMethod(),
                    Rocia.ListBucketsRequest.newBuilder().setTenantId(tenantId).setPage(page).build());
            return new Page<>(response.getBucketsList(), nextCursor(response.getPage()));
        });
    }

    /**
     * Lists the file ids of a bucket ({@code ListFiles}).
     *
     * @param tenantId the tenant
     * @param bucket the bucket
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of file ids
     */
    public CompletableFuture<Page<String>> listFiles(String tenantId, String bucket, Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_files tenant_id=" + tenantId + " bucket=" + bucket + " limit=" + page.getLimit());
            Rocia.ListFilesResponse response = unary("list_files", FileServiceGrpc.getListFilesMethod(),
                    Rocia.ListFilesRequest.newBuilder().setTenantId(tenantId).setBucket(bucket).setPage(page).build());
            return new Page<>(response.getFileIdsList(), nextCursor(response.getPage()));
        });
    }

    // =====================================================================================
    // Tenants
    // =====================================================================================

    /**
     * Lists the tenant ids of the whole deployment ({@code ListTenants}), the one call not scoped
     * to a tenant. A tenant appears only once a write has committed data under it.
     *
     * @param limit the page size, {@code null} for 20
     * @param cursor the cursor of the page to read, {@code null} for the first
     * @return one page of tenant ids
     */
    public CompletableFuture<Page<String>> listTenants(Integer limit, String cursor) {
        return async(() -> {
            Rocia.PageRequest page = page(limit, cursor);
            debug(() -> "list_tenants limit=" + page.getLimit());
            Rocia.ListTenantsResponse response = unary("list_tenants", TenantServiceGrpc.getListTenantsMethod(),
                    Rocia.ListTenantsRequest.newBuilder().setPage(page).build());
            return new Page<>(response.getTenantIdsList(), nextCursor(response.getPage()));
        });
    }

    // =====================================================================================
    // Resilience, authentication, lifecycle
    // =====================================================================================

    /**
     * Runs {@code operation} under {@code policy}, replaying it on {@code ABORTED} (and on
     * {@code UNAVAILABLE} when the policy says so) with exponential backoff and full jitter.
     *
     * <p>Build the idempotency key <strong>once, outside the supplier</strong>, so every attempt
     * carries the same one: a supplier that leaves it unset gets a fresh SDK-generated key per
     * attempt, which the server cannot deduplicate. The first error the policy does not retry,
     * and the last one once attempts run out, are returned as they are.
     *
     * <pre>{@code
     * WriteOptions options = WriteOptions.defaults().withRequestId("import-7:node-1");
     * client.retry(RetryPolicy.defaults().withMaxAttempts(5),
     *         () -> client.putNode("tenant-1", "catalog", "node-1", Map.of("ok", true), options)).join();
     * }</pre>
     *
     * @param policy how to retry
     * @param operation starts one attempt
     * @param <T> the result type
     * @return the first successful result
     */
    public <T> CompletableFuture<T> retry(RetryPolicy policy, Supplier<? extends CompletionStage<T>> operation) {
        Objects.requireNonNull(policy, "policy");
        Objects.requireNonNull(operation, "operation");
        return async(() -> {
            int attempts = policy.effectiveMaxAttempts();
            for (int attempt = 0; ; attempt++) {
                CompletableFuture<T> future;
                try {
                    future = operation.get().toCompletableFuture();
                } catch (RuntimeException e) {
                    future = CompletableFuture.failedFuture(e);
                }
                try {
                    return future.join();
                } catch (CompletionException e) {
                    Throwable cause = normalize(e);
                    if (!(cause instanceof RociaDbException error)
                            || !policy.isRetryable(error)
                            || attempt + 1 >= attempts) {
                        throw cause instanceof Exception exception ? exception : new CompletionException(cause);
                    }
                    Duration delay = policy.delayAfter(attempt);
                    if (!delay.isZero()) {
                        Thread.sleep(delay);
                    }
                }
            }
        });
    }

    /**
     * Refreshes the token now and completes once a fresh one is in hand; concurrent callers share
     * one fetch. A no-op without authentication. Reach for it before re-issuing a
     * {@code uploadFileChunked} or {@code uploadFileStream} that failed with
     * {@code UNAUTHENTICATED}, the two calls nothing replays for you.
     *
     * @return a future completed once refreshed, or failed with an {@code AUTH} error
     */
    public CompletableFuture<Void> refreshAuthToken() {
        if (tokens == null) {
            return CompletableFuture.completedFuture(null);
        }
        return tokens.refreshNow();
    }

    /**
     * Marks the token stale without waiting: the background refresh fetches a new one at its
     * next opportunity. A no-op without authentication.
     */
    public void invalidateAuthToken() {
        if (tokens != null) {
            tokens.requestRefresh();
        }
    }

    /**
     * Stops the token refresh and shuts down the channel the client dialed (gracefully: calls in
     * flight finish). A channel handed to {@link RociaDbBuilder#buildWithChannel} is left open.
     * Idempotent.
     */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (refresh != null) {
            try {
                refresh.close();
            } catch (Exception e) {
                // Stopping a virtual thread loop cannot fail meaningfully.
            }
        }
        if (ownedChannel != null) {
            ownedChannel.shutdown();
        }
    }

    /** @return the host configured on the builder and whether auth is enabled, never a secret */
    @Override
    public String toString() {
        return "RociaDbClient[host=" + host + ", authEnabled=" + (tokens != null) + "]";
    }
}
