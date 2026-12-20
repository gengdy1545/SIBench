package org.sibench.replay;

import com.google.gson.*;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import io.grpc.*;
import io.grpc.stub.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.sibench.adapters.Acknowledgement;
import org.sibench.adapters.IndexDescription;
import org.sibench.adapters.IndexResponse;
import org.sibench.adapters.IndexStatus;
import org.sibench.adapters.IndexTestSupport;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.VersionedIndexBackend;
import org.sibench.adapters.proto.*;
import org.sibench.capture.*;
import org.sibench.config.Digests;
import org.sibench.timing.RunTiming;
import org.sibench.trace.IndexCatalog;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.ProtoTrace;
import org.sibench.trace.WorkUnits;

/**
 * Bounded diagnostic: record a transaction-complete prefix once, then replay its full responses
 * over RPC.
 */
public final class DriverCapacityCheck {
    private static final Gson JSON = new GsonBuilder().setPrettyPrinting().create();
    private static final long MAX_BYTES = 1L << 30;
    private static final int MAGIC = 0x53494243;

    private static final class EndPrefix extends IOException {}

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "record" -> record(Path.of(args[1]), Path.of(args[2]), Long.parseLong(args[3]));
            case "serve", "serve-corrupt" ->
                    serve(
                            Path.of(args[1]),
                            Integer.parseInt(args[2]),
                            args[0].equals("serve-corrupt"));
            case "run" ->
                    run(Path.of(args[1]), args[2], Integer.parseInt(args[3]), Path.of(args[4]));
            case "check-baseline" -> checkBaseline(Path.of(args[1]), Path.of(args[2]));
            case "check-work-units" -> checkWorkUnits(Path.of(args[1]), Path.of(args[2]));
            case "plan" -> plan(Path.of(args[1]), Long.parseLong(args[2]), Path.of(args[3]));
            default ->
                    throw new IllegalArgumentException(
                            "record TRACE OUTPUT RECORD_LIMIT | serve FIXTURE PORT | run FIXTURE ENDPOINT CLIENTS REPORT");
        }
    }

    private static void checkBaseline(Path trace, Path report) throws Exception {
        try (var timing =
                RunTiming.open(report.resolveSibling(report.getFileName() + ".timing.json"))) {
            timing.phase("baseline-only");
            long[] operations = {0};
            long started = System.nanoTime();
            var manifest = org.sibench.trace.TraceManifest.read(trace);
            IndexCatalog.fromManifest(manifest);
            ProtoTrace.source(trace, manifest, "baseline").read(operation -> operations[0]++);
            if (operations[0] != manifest.get("baseline_operations").getAsLong())
                throw new IOException("Proto baseline record count mismatch");
            Files.writeString(
                    report,
                    JSON.toJson(
                            Map.of(
                                    "status",
                                    "passed",
                                    "operations",
                                    operations[0],
                                    "seconds",
                                    (System.nanoTime() - started) / 1e9,
                                    "scope",
                                    "full protobuf baseline count and digests matched its retained manifest; no RPC/backend execution")),
                    StandardOpenOption.CREATE_NEW);
        }
    }

    private static void checkWorkUnits(Path trace, Path report) throws Exception {
        long started = System.nanoTime();
        var units = WorkUnits.read(trace);
        var source =
                JsonParser.parseString(Files.readString(trace.resolve("manifest.json")))
                        .getAsJsonObject();
        if (!units.sha256().equals(source.get("work_units_sha256").getAsString())
                || units.count() != source.get("source_work_units").getAsLong())
            throw new IOException("Work-unit identity mismatch");
        double seconds = (System.nanoTime() - started) / 1e9;
        var indexDigest = java.security.MessageDigest.getInstance("SHA-256");
        var word = java.nio.ByteBuffer.allocate(8);
        for (long id = 1; id <= units.count(); id++) {
            word.clear();
            word.putLong(units.firstEvent(id));
            indexDigest.update(word.array());
        }
        Files.writeString(
                report,
                JSON.toJson(
                        Map.of(
                                "status",
                                "passed",
                                "count",
                                units.count(),
                                "sha256",
                                units.sha256(),
                                "first_source_event",
                                units.firstEvent(1),
                                "last_source_event",
                                units.firstEvent(units.count()),
                                "seconds",
                                seconds,
                                "first_event_index_sha256",
                                java.util.HexFormat.of().formatHex(indexDigest.digest()))),
                StandardOpenOption.CREATE_NEW);
    }

    private static void plan(Path trace, long wanted, Path report) throws Exception {
        var candidates = new ArrayList<Map<String, Object>>();
        var clients = new BitSet();
        long[] records = {0}, queries = {0}, items = {0}, largest = {0};
        long[] next = {1000};
        var targets = ReplayTarget.immediate(operation -> {});
        try (var projection =
                new ReplayProjection(
                        CapacityConfig.of(trace, 128),
                        ReplayProjection.Phase.WORKLOAD,
                        client -> {
                            clients.set(client);
                            return targets.open(client);
                        })) {
            ProtoTrace.source(trace, org.sibench.trace.TraceManifest.read(trace), "workload")
                    .read(
                            operation -> {
                                records[0]++;
                                projection.accept(operation);
                                if (operation.kind() == IndexOperationTrace.SEARCH
                                        && (!operation.grouped()
                                                || operation.expansionPosition() + 1
                                                        == operation.expansionSize())) {
                                    queries[0]++;
                                    items[0] = Math.addExact(items[0], operation.expectedCount());
                                    largest[0] = Math.max(largest[0], operation.expectedCount());
                                }
                                if (operation.kind() == IndexOperationTrace.TRANSACTION_COMMIT
                                        && records[0] >= next[0]) {
                                    candidates.add(
                                            Map.of(
                                                    "records",
                                                    records[0],
                                                    "queries",
                                                    queries[0],
                                                    "expected_result_items",
                                                    items[0],
                                                    "largest_query_items",
                                                    largest[0],
                                                    "used_clients_128",
                                                    clients.cardinality()));
                                    next[0] = Math.max(next[0] * 2, records[0] + 1);
                                    if (records[0] >= wanted) throw new EndPrefix();
                                }
                            });
        } catch (EndPrefix expected) {
        }
        Files.writeString(
                report,
                JSON.toJson(
                        Map.of(
                                "scope",
                                "read-only transaction-complete-prefix planning; not a capacity measurement",
                                "trace",
                                trace.toAbsolutePath().toString(),
                                "candidates",
                                candidates)),
                StandardOpenOption.CREATE_NEW);
    }

    static void prefix(Path trace, long limit, IndexOperationTrace.Consumer consumer)
            throws IOException {
        long[] count = {0};
        try {
            TracePrefetch.read(
                    ProtoTrace.source(
                            trace, org.sibench.trace.TraceManifest.read(trace), "workload"),
                    new IndexOperationTrace.Consumer() {
                        public void accept(IndexOperationTrace.Operation operation)
                                throws IOException {
                            consumer.accept(operation);
                            if (++count[0] == limit) throw new EndPrefix();
                        }

                        public void accept(
                                TraceRecord record, List<IndexOperationTrace.Operation> views)
                                throws IOException {
                            consumer.accept(record, views);
                            count[0] += views.size();
                            if (count[0] >= limit)
                                throw new IOException(
                                        "Prefix must end at a complete transaction boundary");
                        }
                    });
        } catch (EndPrefix expected) {
            return;
        }
        if (count[0] != limit) throw new IOException("Trace prefix was truncated");
    }

    private static void record(Path trace, Path output, long wanted) throws Exception {
        Files.createDirectory(output);
        Files.writeString(output.resolve("INCOMPLETE"), "Response recording not committed\n");
        // The full directory check is outside measured dispatch, and remains part of setup cost.
        System.out.println("phase=preflight");
        var inputTrace = ReplayInput.prepare(trace, CapacityConfig.of(trace, 128));
        long[] records = {0}, queries = {0};
        try {
            ProtoTrace.source(trace, org.sibench.trace.TraceManifest.read(trace), "workload")
                    .read(
                            operation -> {
                                records[0]++;
                                if (operation.kind() == IndexOperationTrace.SEARCH
                                        && (!operation.grouped()
                                                || operation.expansionPosition() + 1
                                                        == operation.expansionSize())) queries[0]++;
                                if (records[0] >= wanted
                                        && operation.kind()
                                                == IndexOperationTrace.TRANSACTION_COMMIT)
                                    throw new EndPrefix();
                            });
        } catch (EndPrefix expected) {
        }
        String binding =
                ReplayInput.binding(
                        org.sibench.trace.TraceManifest.read(trace), CapacityConfig.of(trace, 128));
        // The serialized-byte cap is not an object-heap bound; setup also needs its external
        // heap/deadline limits.
        var recorded = new ConcurrentHashMap<Message, List<IndexResponse>>();
        var bytes = new AtomicLong();
        var rpcCount = new AtomicLong();
        var requests = new TraceRequests(ValueKind.ROW_ID);
        IndexDescription description;
        try (var backend = VersionedIndexBackend.create(output.resolve("index"), ValueKind.ROW_ID);
                var executor = IndexTestSupport.executor(backend)) {
            description = backend.describe();
            var baselineRequests = new TraceRequests(ValueKind.ROW_ID);
            System.out.println("phase=baseline");
            try (var load =
                    new ReplayProjection(
                            CapacityConfig.of(trace, 64),
                            ReplayProjection.Phase.BASELINE,
                            InProcessService.factory(executor::submit, baselineRequests))) {
                inputTrace.baseline().read(load);
                load.finish();
            }
            backend.flush();
            System.out.println("phase=record records=" + records[0] + " queries=" + queries[0]);
            ReplayTarget.Factory factory =
                    client ->
                            new ServiceClient(requests) {
                                @Override
                                CompletableFuture<IndexResponse> transmit(
                                        Message request,
                                        java.util.function.Consumer<IndexResponse> partial)
                                        throws IOException {
                                    rpcCount.incrementAndGet();
                                    var chunks = new ArrayList<IndexResponse>();
                                    java.util.function.Consumer<IndexResponse> keep =
                                            response -> {
                                                if (response.status() != IndexStatus.OK)
                                                    throw new IllegalStateException(
                                                            response.message());
                                                long size =
                                                        bytes.addAndGet(
                                                                1L
                                                                        + ScanResponse.newBuilder()
                                                                                .addAllValues(
                                                                                        response
                                                                                                .values())
                                                                                .build()
                                                                                .getSerializedSize());
                                                if (size > MAX_BYTES)
                                                    throw new IllegalStateException(
                                                            "Response fixture exceeds 1 GiB budget");
                                                chunks.add(response);
                                            };
                                    if (bytes.addAndGet(Any.pack(request).getSerializedSize())
                                            > MAX_BYTES)
                                        throw new IOException("Fixture budget exceeded");
                                    return executor.submit(
                                                    request,
                                                    chunk -> {
                                                        keep.accept(chunk);
                                                        partial.accept(chunk);
                                                    })
                                            .thenApply(
                                                    response -> {
                                                        keep.accept(response);
                                                        var prior =
                                                                recorded.putIfAbsent(
                                                                        request,
                                                                        List.copyOf(chunks));
                                                        if (prior != null && !prior.equals(chunks))
                                                            throw new IllegalStateException(
                                                                    "Identical requests returned different answers");
                                                        return response;
                                                    });
                                }

                                @Override
                                CompletableFuture<Void> localSend() {
                                    return CompletableFuture.completedFuture(null);
                                }
                            };
            try (var replay =
                    new ReplayProjection(
                            CapacityConfig.of(trace, 128),
                            ReplayProjection.Phase.WORKLOAD,
                            factory)) {
                prefix(trace, records[0], replay);
                replay.finish();
                replay.requireClientCoverage();
            }
        }
        if (requests.queries() != queries[0])
            throw new IOException("Incomplete response fixture validation");
        Path binary = output.resolve("responses.bin");
        try (var data =
                new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(binary)))) {
            data.writeInt(MAGIC);
            data.writeUTF(new com.google.gson.Gson().toJson(description));
            data.writeInt(recorded.size());
            // Stable order makes the diagnostic fixture reproducible for the same requests/results.
            for (var request :
                    recorded.keySet().stream()
                            .sorted(
                                    Comparator.comparing(
                                                    (Message m) ->
                                                            m.getDescriptorForType().getFullName())
                                            .thenComparing(
                                                    Message::toByteArray, Arrays::compareUnsigned))
                            .toList()) {
                Any.pack(request).writeDelimitedTo(data);
                var chunks = recorded.get(request);
                data.writeInt(chunks.size());
                for (var response : chunks) writeResponse(data, response);
            }
        }
        var manifest = new LinkedHashMap<String, Object>();
        manifest.put("status", "passed");
        manifest.put("trace", trace.toAbsolutePath().toString());
        manifest.put("trace_manifest_sha256", Digests.sha256(trace.resolve("manifest.json")));
        manifest.put("records", records[0]);
        manifest.put("queries", queries[0]);
        manifest.put("binding", binding);
        manifest.put("rpc_requests", rpcCount.get());
        manifest.put("distinct_requests", recorded.size());
        manifest.put("replay_configuration", CapacityConfig.of(trace, 128).describe());
        manifest.put("serialized_request_response_bytes", bytes.get());
        manifest.put("fixture_sha256", Digests.sha256(binary));
        manifest.put(
                "scope",
                "transaction-complete prefix of the original trace; recorded response counts matched Trace source counts; no trace looping");
        Files.writeString(output.resolve("manifest.json"), JSON.toJson(manifest));
        Files.delete(output.resolve("INCOMPLETE"));
        System.out.println("fixture=complete requests=" + recorded.size());
    }

    private static JsonObject manifest(Path fixture) throws IOException {
        if (Files.exists(fixture.resolve("INCOMPLETE")))
            throw new IOException("Incomplete response fixture");
        var manifest =
                JsonParser.parseString(Files.readString(fixture.resolve("manifest.json")))
                        .getAsJsonObject();
        if (!Digests.sha256(fixture.resolve("responses.bin"))
                .equals(manifest.get("fixture_sha256").getAsString()))
            throw new IOException("Response fixture changed");
        return manifest;
    }

    private static void serve(Path fixture, int port, boolean corrupt) throws Exception {
        var manifest = manifest(fixture);
        var recorded = new HashMap<Message, List<IndexResponse>>();
        IndexDescription description;
        try (var data =
                new DataInputStream(
                        new BufferedInputStream(
                                Files.newInputStream(fixture.resolve("responses.bin"))))) {
            if (data.readInt() != MAGIC) throw new IOException("Invalid fixture");
            description =
                    new com.google.gson.Gson().fromJson(data.readUTF(), IndexDescription.class);
            int count = data.readInt();
            for (int i = 0; i < count; i++) {
                Message request = readRequest(data);
                int chunks = data.readInt();
                var responses = new ArrayList<IndexResponse>();
                for (int c = 0; c < chunks; c++) {
                    var response = readResponse(data);
                    if (corrupt && response.values().size() != 0) {
                        var result = response.values().get(0);
                        var values = new ArrayList<>(response.values());
                        values.set(
                                0,
                                org.sibench.trace.IndexEntry.rowId(
                                        result.asReadOnlyByteBuffer().getLong() + 1));
                        response =
                                new IndexResponse(
                                        response.status(),
                                        response.message(),
                                        values,
                                        response.more());
                    }
                    responses.add(response);
                }
                recorded.put(request, responses);
            }
            if (data.read() != -1) throw new IOException("Extra fixture records");
        }
        var backend = new RecordedBackend(fixture, manifest.get("binding").getAsString(), recorded);
        var server = IndexTestSupport.start(port, backend);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        server.close();
                                    } catch (IOException ignored) {
                                    }
                                }));
        System.out.println("READY port=" + server.port());
        server.awaitTermination();
    }

    /** Immutable, verified responses are loaded once; request handling performs no fixture I/O. */
    static final class RecordedBackend implements IndexTestSupport.BlockingBackend {
        private final Path fixture;
        private final String binding;
        private final Map<Message, List<IndexResponse>> recorded;

        RecordedBackend(Path fixture, String binding, Map<Message, List<IndexResponse>> recorded) {
            this.fixture = fixture;
            this.binding = binding;
            this.recorded = Map.copyOf(recorded);
        }

        public IndexDescription describe() {
            return new IndexDescription(
                    "recorded-response-fixture",
                    ValueKind.ROW_ID,
                    Acknowledgement.ACK_MEMORY,
                    false,
                    "diagnostic responses; no persistent index",
                    fixture.toString());
        }

        private List<IndexResponse> find(Message request) throws IOException {
            var found = recorded.get(request);
            if (found == null) throw new IOException("Request differs from recorded prefix");
            return found;
        }

        public void write(Mutation mutation) throws IOException {
            find(mutation.hasPut() ? mutation.getPut() : mutation.getDelete());
        }

        public void writeBatch(List<Mutation> writes) throws IOException {
            find(WriteBatchRequest.newBuilder().addAllMutations(writes).build());
        }

        public ByteString get(GetRequest get) throws IOException {
            var results = new ArrayList<ByteString>();
            for (var response : find(get)) results.addAll(response.values());
            if (results.size() > 1) throw new IOException("Get fixture has multiple results");
            return results.isEmpty() ? null : results.get(0);
        }

        public void scan(ScanRequest scan, ValueSink output) throws IOException {
            for (var response : find(scan))
                for (var result : response.values()) output.accept(result);
        }

        public void flush() {}

        public void bind(String value) throws IOException {
            if (!binding.equals(value)) throw new IOException("Fixture binding differs");
        }

        public String location() {
            return fixture.toString();
        }

        public void close() {}
    }

    static Message readRequest(DataInputStream data) throws IOException {
        var request = Any.parseDelimitedFrom(data);
        if (request == null) throw new EOFException("Missing fixture request");
        if (!request.getUnknownFields().asMap().isEmpty())
            throw new IOException("Unsupported fixture request fields");
        if (request.is(GetRequest.class)) return request.unpack(GetRequest.class);
        if (request.is(PutRequest.class)) return request.unpack(PutRequest.class);
        if (request.is(DeleteRequest.class)) return request.unpack(DeleteRequest.class);
        if (request.is(ScanRequest.class)) return request.unpack(ScanRequest.class);
        if (request.is(WriteBatchRequest.class)) return request.unpack(WriteBatchRequest.class);
        throw new IOException("Unsupported fixture request type");
    }

    // A published fixture contains only successful completions; reuse the RPC value payload.
    static void writeResponse(DataOutputStream data, IndexResponse response) throws IOException {
        if (response.status() != IndexStatus.OK)
            throw new IOException("Cannot record a failed response");
        data.writeBoolean(response.more());
        ScanResponse.newBuilder().addAllValues(response.values()).build().writeDelimitedTo(data);
    }

    static IndexResponse readResponse(DataInputStream data) throws IOException {
        boolean more = data.readBoolean();
        var response = ScanResponse.parseDelimitedFrom(data);
        if (response == null) throw new EOFException("Missing fixture response");
        if (!response.getUnknownFields().asMap().isEmpty())
            throw new IOException("Unsupported fixture response fields");
        return new IndexResponse(IndexStatus.OK, "", response.getValuesList(), more);
    }

    private static void run(Path fixture, String endpoint, int clients, Path report)
            throws Exception {
        var manifest = manifest(fixture);
        Path trace = Path.of(manifest.get("trace").getAsString());
        if (!Digests.sha256(trace.resolve("manifest.json"))
                .equals(manifest.get("trace_manifest_sha256").getAsString()))
            throw new IOException("Source trace manifest changed");
        var requests = new TraceRequests(ValueKind.ROW_ID);
        var config = CapacityConfig.of(trace, clients);
        var recordedConfig = manifest.getAsJsonObject("replay_configuration").deepCopy();
        var actualConfig = new Gson().toJsonTree(config.describe()).getAsJsonObject();
        recordedConfig.remove("client_count");
        actualConfig.remove("client_count");
        if (!recordedConfig.equals(actualConfig))
            throw new IOException("Replay settings differ from the recorded fixture");
        long started = System.nanoTime();
        Map<String, Object> dispatch;
        Map<String, Object> transport;
        try (var remote =
                        new GrpcService(
                                endpoint, requests, manifest.get("binding").getAsString(), 60);
                var replay =
                        new ReplayProjection(
                                config, ReplayProjection.Phase.WORKLOAD, remote.factory())) {
            prefix(trace, manifest.get("records").getAsLong(), replay);
            replay.finish();
            replay.requireClientCoverage();
            dispatch = replay.describe();
            transport = remote.transport();
        }
        if (requests.queries() != manifest.get("queries").getAsLong())
            throw new IOException("Query coverage mismatch");
        if (requests.rpcRequests() != manifest.get("rpc_requests").getAsLong())
            throw new IOException("RPC coverage mismatch");
        var result = new LinkedHashMap<String, Object>();
        result.put("status", "passed");
        result.put("clients", clients);
        result.put("configuration", config.describe());
        result.put("seconds", (System.nanoTime() - started) / 1e9);
        result.put("dispatch", dispatch);
        result.put("transport", transport);
        result.put("queries", requests.queries());
        result.put("result_items", requests.checkedResults());
        result.put("request_bytes", requests.requestBytes());
        result.put("result_bytes", requests.resultBytes());
        result.put("rpc_requests", requests.rpcRequests());
        result.put("fixture_sha256", manifest.get("fixture_sha256").getAsString());
        result.put(
                "scope",
                "finite same-prefix full-response RPC calibration; fixture emitter/transport/checker can bottleneck; no sustained-rate or index-upper-bound claim");
        Files.writeString(report, JSON.toJson(result), StandardOpenOption.CREATE_NEW);
        System.out.println("passed clients=" + clients + " queries=" + requests.queries());
    }
}
