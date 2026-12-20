package org.sibench.replay;

import com.google.gson.GsonBuilder;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.sibench.adapters.Acknowledgement;
import org.sibench.adapters.IndexDescription;
import org.sibench.adapters.IndexTestSupport;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;

/** Diagnostic receiver consumes every baseline field and emits the normal empty write ACK. */
public final class BaselineCapacityCheck {
    private static final com.google.gson.Gson JSON = new GsonBuilder().setPrettyPrinting().create();

    private static final class EndWindow extends IOException {}

    static final class Fingerprint {
        private final LongAdder count = new LongAdder(), sum = new LongAdder();
        private final LongAccumulator xor = new LongAccumulator((a, b) -> a ^ b, 0);
        private final ThreadLocal<ByteBuffer> buffer =
                ThreadLocal.withInitial(() -> ByteBuffer.allocate(256));

        private static long mix(long x) {
            x ^= x >>> 30;
            x *= 0xbf58476d1ce4e5b9L;
            x ^= x >>> 27;
            x *= 0x94d049bb133111ebL;
            return x ^ (x >>> 31);
        }

        private static long bytes(long h, ByteString bytes) {
            h = mix(h ^ bytes.size());
            for (int i = 0; i < bytes.size(); i++)
                h = (h ^ (bytes.byteAt(i) & 255)) * 0x100000001b3L;
            return h;
        }

        private long bytes(long h, IndexKey key) {
            ByteBuffer b = buffer.get();
            if (b.capacity() < key.length()) {
                b = ByteBuffer.allocate(key.length());
                buffer.set(b);
            }
            b.clear();
            key.writeTo(b);
            h = mix(h ^ b.position());
            for (int i = 0; i < b.position(); i++) h = (h ^ (b.get(i) & 255)) * 0x100000001b3L;
            return h;
        }

        private void add(long h) {
            h = mix(h);
            count.increment();
            sum.add(h);
            xor.accumulate(h);
        }

        void operation(IndexOperationTrace.Operation op) throws IOException {
            if (op.kind() != IndexOperationTrace.INSERT || op.version() != 0)
                throw new IOException("Not a baseline INSERT");
            long h = mix(((long) op.table() << 32) ^ op.index()) ^ mix(op.rowId());
            h = bytes(h, op.key());
            h = op.index() == 0 ? mix(h) : bytes(h, op.indexedValue());
            add(h);
        }

        void write(Mutation mutation) throws IOException {
            if (!mutation.hasPut()
                    || mutation.getPut().getTs() != 0
                    || mutation.getPut().getValue().size() != 8)
                throw new IOException("Not a RowID baseline Put");
            var write = mutation.getPut();
            var key = IndexEntry.decode(write.getKey());
            long h =
                    mix(((long) key.table() << 32) ^ key.index())
                            ^ mix(write.getValue().asReadOnlyByteBuffer().getLong());
            h = bytes(h, key.primaryKey());
            h = key.index() == 0 ? mix(h) : bytes(h, key.indexedValue());
            add(h);
        }

        Map<String, Long> summary() {
            return Map.of("members", count.sum(), "sum64", sum.sum(), "xor64", xor.get());
        }
    }

    static final class Sink implements IndexTestSupport.BlockingBackend {
        final Fingerprint received = new Fingerprint();
        final Path report;
        final boolean dropFirst;
        final AtomicBoolean dropped = new AtomicBoolean();
        String binding = "";

        Sink(Path report, boolean dropFirst) {
            this.report = report;
            this.dropFirst = dropFirst;
        }

        public IndexDescription describe() {
            return new IndexDescription(
                    "baseline-transport-field-check-sink",
                    ValueKind.ROW_ID,
                    Acknowledgement.ACK_MEMORY,
                    false,
                    "diagnostic field receiver; no index storage",
                    location());
        }

        public void write(Mutation write) throws IOException {
            if (dropFirst && dropped.compareAndSet(false, true)) return;
            received.write(write);
            flush();
        }

        public ByteString get(GetRequest get) throws IOException {
            throw new IOException("Baseline-only diagnostic receiver");
        }

        public void scan(ScanRequest scan, ValueSink output) throws IOException {
            throw new IOException("Baseline-only diagnostic receiver");
        }

        public void flush() throws IOException {
            Files.writeString(report, JSON.toJson(received.summary()) + "\n");
        }

        public void bind(String value) throws IOException {
            if (!binding.isEmpty() && !binding.equals(value))
                throw new IOException("Different binding");
            binding = value;
        }

        public String location() {
            return "diagnostic-baseline-sink";
        }

        public void close() throws IOException {
            flush();
        }
    }

    static void verify(Fingerprint expected, Map<String, Long> actual) throws IOException {
        if (!expected.summary().equals(actual))
            throw new IOException("Baseline transport fields differ");
    }

    static Map<String, Long> difference(Map<String, Long> after, Map<String, Long> before) {
        return Map.of(
                "members",
                after.get("members") - before.get("members"),
                "sum64",
                after.get("sum64") - before.get("sum64"),
                "xor64",
                after.get("xor64") ^ before.get("xor64"));
    }

    private static Map<String, Long> received(Path path) throws IOException {
        if (!Files.exists(path)) return Map.of("members", 0L, "sum64", 0L, "xor64", 0L);
        var json = com.google.gson.JsonParser.parseString(Files.readString(path)).getAsJsonObject();
        var out = new HashMap<String, Long>();
        for (var key : List.of("members", "sum64", "xor64"))
            out.put(key, json.get(key).getAsLong());
        return out;
    }

    static Map<String, Object> run(
            Path trace,
            String endpoint,
            int clients,
            Path receiver,
            Path report,
            long windowSeconds,
            ReplayInput.Input prepared)
            throws Exception {
        long preparing = System.nanoTime();
        var config = CapacityConfig.of(trace, clients);
        var input = prepared == null ? ReplayInput.prepare(trace, config) : prepared;
        var expected = new Fingerprint();
        var requests = new TraceRequests(ValueKind.ROW_ID);
        var before = received(receiver);
        boolean complete = true;
        Map<String, Object> dispatch;
        double setupSeconds = (System.nanoTime() - preparing) / 1e9;
        long memberLimit = Long.getLong("sibench.capacity.members", Long.MAX_VALUE);
        long started = System.nanoTime();
        Files.writeString(
                report.resolveSibling(report.getFileName() + ".started"),
                Long.toString(System.currentTimeMillis()));
        try (var remote =
                        new GrpcService(
                                endpoint,
                                requests,
                                "baseline-capacity " + trace.toAbsolutePath(),
                                60);
                var projection =
                        new ReplayProjection(
                                config, ReplayProjection.Phase.BASELINE, remote.factory())) {
            try {
                input.baseline()
                        .read(
                                new IndexOperationTrace.Consumer() {
                                    private void count(IndexOperationTrace.Operation op)
                                            throws IOException {
                                        if (expected.count.sum() >= memberLimit
                                                || windowSeconds > 0
                                                        && (expected.count.sum() & 4095) == 0
                                                        && System.nanoTime() - started
                                                                >= windowSeconds * 1_000_000_000L)
                                            throw new EndWindow();
                                        expected.operation(op);
                                    }

                                    public void accept(IndexOperationTrace.Operation op)
                                            throws IOException {
                                        count(op);
                                        projection.accept(op);
                                    }

                                    public void accept(
                                            TraceRecord record,
                                            List<IndexOperationTrace.Operation> views)
                                            throws IOException {
                                        for (var op : views) count(op);
                                        projection.accept(record, views);
                                    }
                                });
            } catch (EndWindow stop) {
                complete = false;
            }
            Files.writeString(
                    report.resolveSibling(report.getFileName() + ".submission-stopped"),
                    Long.toString(System.currentTimeMillis()));
            projection.finish();
            dispatch = projection.describe();
        }
        double seconds = (System.nanoTime() - started) / 1e9;
        verify(expected, difference(received(receiver), before));
        var out = new LinkedHashMap<String, Object>();
        out.put("status", "passed");
        out.put("clients", clients);
        out.put("complete_baseline", complete);
        out.put("setup_seconds", setupSeconds);
        out.put("seconds", seconds);
        out.put("field_fingerprint", expected.summary());
        out.put("request_bytes", requests.requestBytes());
        out.put("dispatch", dispatch);
        out.put("preflight", input.preflight());
        out.put(
                "scope",
                "same verified input; actual batch conversion/RPC/ACK path plus independent commutative field fingerprint; receiver has no index storage; full canonical SHA checked only if complete_baseline=true, otherwise prior full reference/oracle proof reused for immutable input; finite window, not backend throughput");
        Files.writeString(report, JSON.toJson(out) + "\n", StandardOpenOption.CREATE_NEW);
        return out;
    }

    public static void main(String[] args) throws Exception {
        if (args[0].startsWith("serve")) {
            var sink = new Sink(Path.of(args[2]), args[0].equals("serve-drop"));
            var server = IndexTestSupport.start(Integer.parseInt(args[1]), sink);
            Runtime.getRuntime()
                    .addShutdownHook(
                            new Thread(
                                    () -> {
                                        try {
                                            server.close();
                                        } catch (IOException ignored) {
                                        }
                                    }));
            System.out.println("READY " + server.port());
            server.awaitTermination();
        } else if (args[0].equals("series")) {
            Path trace = Path.of(args[1]), receiver = Path.of(args[3]), output = Path.of(args[4]);
            var config = CapacityConfig.of(trace, 128);
            long start = System.nanoTime();
            var input = ReplayInput.prepare(trace, config);
            double setup = (System.nanoTime() - start) / 1e9;
            var paths = new ArrayList<String>();
            int[] clients = {64, 1, 128, 128, 1, 64};
            for (int i = 0; i < clients.length; i++) {
                Path report = output.resolve("clients-" + clients[i] + "-" + i + ".json");
                run(trace, args[2], clients[i], receiver, report, Long.parseLong(args[5]), input);
                paths.add(report.getFileName().toString());
                System.out.println("completed " + report.getFileName());
            }
            Files.writeString(
                    output.resolve("series.json"),
                    JSON.toJson(
                                    Map.of(
                                            "status",
                                            "passed",
                                            "setup_seconds",
                                            setup,
                                            "reports",
                                            paths,
                                            "cache",
                                            "one driver and receiver JVM across balanced trials; same immutable input; each trial starts from baseline beginning, no cycling within a trial"))
                            + "\n",
                    StandardOpenOption.CREATE_NEW);
        } else
            run(
                    Path.of(args[1]),
                    args[2],
                    Integer.parseInt(args[3]),
                    Path.of(args[4]),
                    Path.of(args[5]),
                    Long.parseLong(args[6]),
                    null);
    }
}
