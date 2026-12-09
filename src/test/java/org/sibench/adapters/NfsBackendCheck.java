package org.sibench.adapters;

import com.google.gson.GsonBuilder;
import com.google.protobuf.ByteString;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.sibench.adapters.proto.DeleteRequest;
import org.sibench.adapters.proto.GetRequest;
import org.sibench.adapters.proto.Mutation;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.adapters.proto.ScanRequest;
import org.sibench.config.SibenchConfig;
import org.sibench.trace.IndexEntry;

/** Explicit, bounded NFS/COS check. The orchestrator owns timeouts and SIGKILL, never close(). */
public final class NfsBackendCheck {
    private static final int ROWS = 1024;
    private static final int BATCH = 32;

    public static void main(String[] args) throws Exception {
        if (args.length != 4)
            throw new IllegalArgumentException("Expected CONFIG SERVICE_CONFIG PHASE REPORT");
        Path report = Path.of(args[3]);
        if (Files.exists(report)) throw new IOException("Report already exists: " + report);
        var result = new LinkedHashMap<String, Object>();
        result.put("phase", args[2]);
        result.put("pid", ProcessHandle.current().pid());
        long started = System.nanoTime();
        try {
            var config =
                    ServiceConfig.ofServer(
                            Path.of(""), Path.of(args[1]), SibenchConfig.read(Path.of(args[0])));
            if (!config.adapter().equals("rocksdb_cloud"))
                throw new IOException(
                        "The NFS check requires RocksDB-Cloud; SlateDB uses object storage only");
            String type = Files.getFileStore(config.path().getParent()).type();
            if (!type.startsWith("nfs"))
                throw new IOException("Expected an NFS path, found " + type);
            result.put("filesystem", type);
            result.put("path", config.path().toString());
            switch (args[2]) {
                case "seed" -> seed(config, result);
                case "writer" -> writer(config, result, report, started);
                case "verify" -> verify(config, result);
                case "lock" -> lock(config, result);
                default -> throw new IllegalArgumentException("Unknown phase " + args[2]);
            }
            result.put("status", "passed");
        } catch (Exception failure) {
            result.put("status", "failed");
            result.put("error", failure.toString());
            save(report, result, started);
            throw failure;
        }
        save(report, result, started);
    }

    private static void seed(ServiceConfig config, Map<String, Object> result) throws Exception {
        if (config.reopen() || config.wal())
            throw new IOException("Seed requires a new no-WAL index and explicit flush");
        try (var backend = config.backend()) {
            result.put("description", backend.describe());
            var times = new ArrayList<Long>();
            for (int first = 0; first < ROWS; first += BATCH) {
                var batch = new ArrayList<Mutation>();
                for (int i = first; i < first + BATCH; i++) batch.add(put(i, 10, 10000 + i));
                long begin = System.nanoTime();
                backend.writeBatchAsync(batch).get();
                times.add(System.nanoTime() - begin);
            }
            result.put("write_latency", latency(times));
            result.put("validation", check(backend, false));
            backend.flush();
            result.put("statistics", backend.statistics());
        }
    }

    private static void writer(
            ServiceConfig config, Map<String, Object> result, Path report, long started)
            throws Exception {
        requireDurable(config);
        // Intentionally no try-with-resources: the parent kills this process after observing ACK.
        var backend = config.backend();
        if (backend.describe().writeAck() != Acknowledgement.ACK_WAL)
            throw new IOException("The writer does not declare WAL acknowledgement");
        result.put("description", backend.describe());
        System.out.println("READY " + ProcessHandle.current().pid());
        System.out.flush();
        var input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        if (!"WRITE".equals(input.readLine())) throw new IOException("Expected WRITE");
        var batchTimes = new ArrayList<Long>();
        for (int first = 0; first < ROWS; first += BATCH) {
            var batch = new ArrayList<Mutation>();
            for (int i = first; i < first + BATCH; i++) {
                batch.add(
                        i % 2 == 0
                                ? put(i, 20, 20000 + i)
                                : Mutation.newBuilder()
                                        .setDelete(
                                                DeleteRequest.newBuilder().setKey(key(i)).setTs(20))
                                        .build());
            }
            long begin = System.nanoTime();
            backend.writeBatchAsync(batch).get();
            batchTimes.add(System.nanoTime() - begin);
        }
        var singleTimes = new ArrayList<Long>();
        for (int i : new int[] {1, 0}) {
            long begin = System.nanoTime();
            backend.writeAsync(put(i, 30, 30000 + i)).get();
            singleTimes.add(System.nanoTime() - begin);
        }
        result.put("batch_write_latency", latency(batchTimes));
        result.put("single_write_latency", latency(singleTimes));
        result.put("acknowledged_mutations", ROWS + 2);
        result.put("explicit_flush_after_writes", false);
        result.put("statistics", backend.statistics());
        result.put("status", "acknowledged_waiting_for_sigkill");
        save(report, result, started);
        System.out.println("ACK " + ProcessHandle.current().pid());
        System.out.flush();
        // Remain alive without invoking flush or shutdown hooks until the orchestrator sends
        // SIGKILL.
        if (input.readLine() == null) throw new IOException("Parent disconnected before SIGKILL");
        throw new IOException("Unexpected command after ACK");
    }

    private static void verify(ServiceConfig config, Map<String, Object> result) throws Exception {
        requireDurable(config);
        try (var backend = config.backend()) {
            result.put("description", backend.describe());
            result.put("validation", check(backend, true));
            result.put("statistics", backend.statistics());
        }
    }

    private static void lock(ServiceConfig config, Map<String, Object> result) throws Exception {
        requireDurable(config);
        IndexBackend unexpected;
        try {
            unexpected = config.backend();
        } catch (IOException failure) {
            // The orchestrator independently requires a failed locking syscall on this directory's
            // LOCK file.
            result.put("rejected_second_opener", failure.toString());
            return;
        }
        unexpected.close();
        throw new IOException("Two writers opened the same NFS database directory");
    }

    private static void requireDurable(ServiceConfig config) throws IOException {
        if (!config.reopen() || !config.wal())
            throw new IOException("Expected reopen with WAL enabled");
    }

    static Map<String, Object> check(IndexBackend backend, boolean updated) throws IOException {
        long gets = 0, scans = 0, scanValues = 0;
        for (int ts : new int[] {9, 10, 19, 20, 29, 30}) {
            for (int i = 0; i < ROWS; i++) {
                ByteString actual =
                        backend.get(GetRequest.newBuilder().setKey(key(i)).setReadTs(ts).build());
                if (!Objects.equals(expected(i, ts, updated), actual))
                    throw new IOException("Get value mismatch at key " + i + ", timestamp " + ts);
                gets++;
            }
            for (boolean reverse : new boolean[] {false, true}) {
                for (int limit : new int[] {0, 7}) {
                    var expected = new ArrayList<ByteString>();
                    for (int i = 3; i < ROWS - 3; i++) {
                        ByteString value = expected(i, ts, updated);
                        if (value != null) expected.add(value);
                    }
                    if (reverse) Collections.reverse(expected);
                    if (limit > 0 && expected.size() > limit)
                        expected = new ArrayList<>(expected.subList(0, limit));
                    var actual = new ArrayList<ByteString>();
                    backend.scan(
                            ScanRequest.newBuilder()
                                    .setStartKey(key(3))
                                    .setEndKey(key(ROWS - 3))
                                    .setReadTs(ts)
                                    .setReverse(reverse)
                                    .setLimit(limit)
                                    .build(),
                            actual::add);
                    if (!expected.equals(actual))
                        throw new IOException(
                                "Scan mismatch at timestamp "
                                        + ts
                                        + ", reverse "
                                        + reverse
                                        + ", limit "
                                        + limit);
                    scans++;
                    scanValues += actual.size();
                }
            }
        }
        return Map.of(
                "gets",
                gets,
                "scans",
                scans,
                "scan_values",
                scanValues,
                "oracle",
                "closed-form row IDs, deletes and reinserts at timestamps 10, 20 and 30");
    }

    private static ByteString expected(int i, int ts, boolean updated) {
        if (ts < 10) return null;
        if (!updated || ts < 20) return IndexEntry.rowId(10000 + i);
        if (ts >= 30 && i < 2) return IndexEntry.rowId(30000 + i);
        return i % 2 == 0 ? IndexEntry.rowId(20000 + i) : null;
    }

    private static ByteString key(int i) {
        return ByteString.copyFromUtf8(String.format(java.util.Locale.ROOT, "key-%04d", i));
    }

    private static Mutation put(int i, long ts, long value) {
        return Mutation.newBuilder()
                .setPut(
                        PutRequest.newBuilder()
                                .setKey(key(i))
                                .setTs(ts)
                                .setValue(IndexEntry.rowId(value)))
                .build();
    }

    private static Map<String, Object> latency(List<Long> nanos) {
        var sorted = new ArrayList<>(nanos);
        Collections.sort(sorted);
        return Map.of(
                "requests",
                sorted.size(),
                "total_ms",
                sorted.stream().mapToLong(Long::longValue).sum() / 1e6,
                "p50_ms",
                sorted.get((sorted.size() - 1) / 2) / 1e6,
                "p99_ms",
                sorted.get((int) Math.ceil(sorted.size() * 0.99) - 1) / 1e6);
    }

    private static void save(Path report, Map<String, Object> result, long started)
            throws IOException {
        result.put("elapsed_seconds", (System.nanoTime() - started) / 1e9);
        Files.writeString(
                report,
                new GsonBuilder().setPrettyPrinting().create().toJson(result) + "\n",
                StandardOpenOption.CREATE_NEW);
    }
}
