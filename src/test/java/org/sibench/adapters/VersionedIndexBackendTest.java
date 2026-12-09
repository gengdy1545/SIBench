package org.sibench.adapters;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexEntry;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.IndexOperationTrace.Range;
import org.sibench.trace.IndexReferenceReplay;
import org.sibench.trace.IndexReferenceReplay.LookupResult;
import org.sibench.trace.OperationRequests;
import org.sibench.trace.VersionedOperations;

/** The RocksDB backend answers every search exactly as the reference model does. */
public class VersionedIndexBackendTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static final int TABLE = VersionedOperations.TABLE, ROWS = VersionedOperations.ROWS;

    @Test
    public void initializationFailureClosesTheStoreAndPreservesTheFirstError() throws Exception {
        for (String action : List.of("created", "reopened")) {
            int[] closed = {0};
            var original = new java.io.IOException("injected metadata failure");
            var store =
                    (OrderedStore)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    OrderedStore.class.getClassLoader(),
                                    new Class<?>[] {OrderedStore.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("close")) {
                                            closed[0]++;
                                            throw new java.io.IOException("injected close failure");
                                        }
                                        throw original;
                                    });
            var method =
                    VersionedIndexBackend.class.getDeclaredMethod(
                            action, OrderedStore.class, ValueKind.class);
            method.setAccessible(true);
            var error =
                    assertThrows(
                            java.lang.reflect.InvocationTargetException.class,
                            () -> method.invoke(null, store, ValueKind.ROW_ID));
            assertSame(original, error.getCause());
            assertEquals(1, closed[0]);
            assertEquals("injected close failure", original.getSuppressed()[0].getMessage());
        }
    }

    private VersionedIndexBackend load(List<Operation> operations, ValueKind kind)
            throws Exception {
        var backend =
                VersionedIndexBackend.create(
                        temporary
                                .getRoot()
                                .toPath()
                                .resolve("db-" + kind + "-" + System.nanoTime()),
                        kind);
        for (Operation operation : operations) {
            var response =
                    IndexTestSupport.execute(backend, OperationRequests.request(operation, kind));
            assertEquals(response.message(), IndexStatus.OK, response.status());
        }
        return backend;
    }

    private static ScanRequest search(int index, Range range, long time) {
        return ScanRequest.newBuilder()
                .setReadTs(time)
                .setReverse(range.descending())
                .setLimit(range.limit())
                .setStartKey(
                        IndexEntry.bound(
                                TABLE,
                                index,
                                range.lower(),
                                range.lower() != null && !range.lowerInclusive()))
                .setEndKey(
                        IndexEntry.bound(
                                TABLE,
                                index,
                                range.upper(),
                                range.upper() == null || range.upperInclusive()))
                .build();
    }

    private static void same(
            String what, List<LookupResult> expected, List<ByteString> actual, boolean rowIds)
            throws Exception {
        assertEquals(what + " size", expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            LookupResult e = expected.get(i);
            ByteString a = actual.get(i);
            ByteString wanted =
                    rowIds
                            ? IndexEntry.rowId(e.value())
                            : IndexEntry.locator(e.value(), e.position());
            assertEquals(what + " value " + i, wanted, a);
        }
    }

    @Test
    public void answersLikeTheReferenceModel() throws Exception {
        for (boolean rowIds : new boolean[] {false, true}) {
            for (long seed : new long[] {1, 2, 3}) {
                var operations = VersionedOperations.stream(seed);
                long last = operations.stream().mapToLong(Operation::version).max().orElse(0);
                var kind = rowIds ? ValueKind.ROW_ID : ValueKind.LOCATOR;
                try (var model = new IndexReferenceReplay(rowIds, true);
                        var backend = load(operations, kind)) {
                    for (Operation operation : operations) model.accept(operation);
                    var random = new Random(seed);
                    for (long time = 0; time <= last; time += 1 + random.nextInt(7)) {
                        for (int index = 0; index <= 2; index++) {
                            int top =
                                    index == 0
                                            ? ROWS + 40
                                            : index == 1 ? VersionedOperations.VALUES : 5;
                            for (int trial = 0; trial < 12; trial++) {
                                IndexKey lower =
                                        random.nextInt(4) == 0
                                                ? null
                                                : IndexKey.ofInt(random.nextInt(top + 4) - 2);
                                IndexKey upper =
                                        random.nextInt(4) == 0
                                                ? null
                                                : IndexKey.ofInt(random.nextInt(top + 4) - 2);
                                if (trial % 3 == 0) upper = lower;
                                Range range =
                                        new Range(
                                                lower,
                                                random.nextBoolean() || trial % 3 == 0,
                                                upper,
                                                random.nextBoolean() || trial % 3 == 0,
                                                random.nextBoolean(),
                                                random.nextBoolean() ? 0 : 1 + random.nextInt(9));
                                same(
                                        "index " + index + " at " + time + " " + range,
                                        model.search(TABLE, index, range, time),
                                        IndexTestSupport.scan(backend, search(index, range, time)),
                                        rowIds);
                            }
                        }
                        // Pinned entries: one (value, PK) of a secondary index.
                        for (int id = 1; id <= ROWS + 40; id += 1 + random.nextInt(20)) {
                            IndexKey value =
                                    IndexKey.ofInt(random.nextInt(VersionedOperations.VALUES));
                            var pinned =
                                    GetRequest.newBuilder()
                                            .setKey(
                                                    new IndexEntry(
                                                                    TABLE,
                                                                    1,
                                                                    value,
                                                                    IndexKey.ofInt(id))
                                                            .bytes())
                                            .setReadTs(time)
                                            .build();
                            LookupResult entry =
                                    model.lookupEntry(TABLE, 1, IndexKey.ofInt(id), value, time);
                            var actual = backend.get(pinned);
                            same(
                                    "pinned " + id + " at " + time,
                                    entry == null ? List.of() : List.of(entry),
                                    actual == null ? List.of() : List.of(actual),
                                    rowIds);
                        }
                    }
                }
            }
        }
    }

    private static void put(
            VersionedIndexBackend backend,
            int index,
            int value,
            int pk,
            long version,
            long rowId,
            boolean deleted)
            throws Exception {
        var key =
                new IndexEntry(
                                TABLE,
                                index,
                                index == 0 ? null : IndexKey.ofInt(value),
                                IndexKey.ofInt(pk))
                        .bytes();
        var mutation = Mutation.newBuilder();
        if (deleted) mutation.setDelete(DeleteRequest.newBuilder().setKey(key).setTs(version));
        else
            mutation.setPut(
                    PutRequest.newBuilder()
                            .setKey(key)
                            .setTs(version)
                            .setValue(IndexEntry.rowId(rowId)));
        backend.writeAsync(mutation.build());
    }

    private static LookupResult row(int pk, long version, long rowId) {
        return new LookupResult(IndexKey.ofInt(pk), version, rowId, 0);
    }

    @Test
    public void opaqueKeysKeepSeparateHistoriesAndHalfOpenScanBounds() throws Exception {
        var keys =
                List.of(
                        ByteString.EMPTY,
                        ByteString.copyFrom(new byte[] {0}),
                        ByteString.copyFrom(new byte[] {0, (byte) 255}),
                        ByteString.copyFromUtf8("a"),
                        ByteString.copyFrom(new byte[] {'a', 0}),
                        ByteString.copyFromUtf8("ab"),
                        ByteString.copyFrom(new byte[] {(byte) 255}),
                        ByteString.copyFrom(new byte[] {(byte) 255, 0}));
        var order = ByteString.unsignedLexicographicalComparator();
        ByteString a = keys.get(3), ab = keys.get(5), updated = ByteString.copyFromUtf8("new");
        try (var backend = load(List.of(), ValueKind.ROW_ID)) {
            // Arrival order differs from timestamp order; values have no RowID/Locator shape.
            backend.writeAsync(
                    Mutation.newBuilder()
                            .setPut(PutRequest.newBuilder().setKey(a).setTs(4).setValue(updated))
                            .build());
            for (var key : keys)
                backend.writeAsync(
                        Mutation.newBuilder()
                                .setPut(PutRequest.newBuilder().setKey(key).setTs(1).setValue(key))
                                .build());
            backend.writeAsync(
                    Mutation.newBuilder()
                            .setDelete(DeleteRequest.newBuilder().setKey(a).setTs(3))
                            .build());
            backend.writeAsync(
                    Mutation.newBuilder()
                            .setDelete(DeleteRequest.newBuilder().setKey(ab).setTs(5))
                            .build());
            for (long ts : new long[] {0, 1, 3, 4, 5, Long.MAX_VALUE}) {
                var expected = new java.util.LinkedHashMap<ByteString, ByteString>();
                for (var key : keys) {
                    ByteString result =
                            ts == 0 || key.equals(a) && ts == 3 || key.equals(ab) && ts >= 5
                                    ? null
                                    : (key.equals(a) && ts >= 4 ? updated : key);
                    assertEquals(
                            result,
                            backend.get(GetRequest.newBuilder().setKey(key).setReadTs(ts).build()));
                    if (result != null) expected.put(key, result);
                }
                for (boolean reverse : new boolean[] {false, true}) {
                    var wanted = new ArrayList<>(expected.values());
                    if (reverse) java.util.Collections.reverse(wanted);
                    var scan = ScanRequest.newBuilder().setReadTs(ts).setReverse(reverse);
                    assertEquals(wanted, IndexTestSupport.scan(backend, scan.build()));
                    assertEquals(
                            wanted.subList(0, Math.min(2, wanted.size())),
                            IndexTestSupport.scan(backend, scan.clone().setLimit(2).build()));
                    var end = ByteString.copyFromUtf8("b");
                    var bounded =
                            new ArrayList<>(
                                    expected.entrySet().stream()
                                            .filter(
                                                    r ->
                                                            order.compare(r.getKey(), a) >= 0
                                                                    && order.compare(
                                                                                    r.getKey(), end)
                                                                            < 0)
                                            .map(java.util.Map.Entry::getValue)
                                            .toList());
                    if (reverse) java.util.Collections.reverse(bounded);
                    assertEquals(
                            bounded,
                            IndexTestSupport.scan(
                                    backend, scan.clone().setStartKey(a).setEndKey(end).build()));
                    assertTrue(
                            IndexTestSupport.scan(
                                            backend,
                                            scan.clone().setEndKey(ByteString.EMPTY).build())
                                    .isEmpty());
                    assertEquals(
                            wanted,
                            IndexTestSupport.scan(
                                    backend, scan.clone().setStartKey(ByteString.EMPTY).build()));
                }
            }
        }
    }

    @Test
    public void rangesSkipInvisibleEntriesWithoutSkippingTheirVisibleSuccessors() throws Exception {
        try (var backend = load(List.of(), ValueKind.ROW_ID)) {
            put(backend, 0, 0, 1, 0, 11, false);
            put(backend, 0, 0, 1, 2, 12, false);
            put(backend, 0, 0, 1, 4, 12, true);
            put(backend, 0, 0, 1, 7, 17, false);
            put(backend, 0, 0, 2, 5, 25, false); // Entire entry is invisible at version zero.
            put(backend, 0, 0, 3, 0, 30, false);
            put(backend, 0, 0, 3, 6, 36, false);
            put(backend, 0, 0, 4, 0, 40, false);
            put(backend, 0, 0, 4, 5, 45, false);
            for (boolean descending : new boolean[] {false, true}) {
                Range bounds =
                        new Range(IndexKey.ofInt(1), true, IndexKey.ofInt(4), true, descending, 0);
                var initial = new ArrayList<>(List.of(row(1, 0, 11), row(3, 0, 30), row(4, 0, 40)));
                var deleted = new ArrayList<>(List.of(row(3, 0, 30), row(4, 0, 40)));
                var reinserted =
                        new ArrayList<>(
                                List.of(
                                        row(1, 7, 17),
                                        row(2, 5, 25),
                                        row(3, 6, 36),
                                        row(4, 5, 45)));
                if (descending) {
                    java.util.Collections.reverse(initial);
                    java.util.Collections.reverse(deleted);
                    java.util.Collections.reverse(reinserted);
                }
                same(
                        "initial",
                        initial,
                        IndexTestSupport.scan(backend, search(0, bounds, 0)),
                        true);
                same(
                        "tombstone hides older rows",
                        deleted,
                        IndexTestSupport.scan(backend, search(0, bounds, 4)),
                        true);
                same(
                        "reinserted identity",
                        reinserted,
                        IndexTestSupport.scan(backend, search(0, bounds, 7)),
                        true);
                same(
                        "limit counts visible rows",
                        initial.subList(0, 2),
                        IndexTestSupport.scan(
                                backend, search(0, bounds, 0).toBuilder().setLimit(2).build()),
                        true);
                Range exclusive =
                        new Range(
                                IndexKey.ofInt(1), false, IndexKey.ofInt(4), false, descending, 0);
                same(
                        "invisible lower entry then visible successor",
                        List.of(row(3, 0, 30)),
                        IndexTestSupport.scan(backend, search(0, exclusive, 0)),
                        true);
            }
        }
    }

    @Test
    public void secondaryVersionSkippingKeepsValueAndPrimaryKeyTogether() throws Exception {
        try (var backend = load(List.of(), ValueKind.ROW_ID)) {
            put(backend, 1, 10, 1, 0, 11, false);
            put(backend, 1, 10, 1, 4, 11, true);
            put(backend, 1, 20, 1, 7, 17, false);
            put(backend, 1, 10, 2, 5, 25, false);
            put(backend, 1, 10, 3, 0, 30, false);
            put(backend, 1, 20, 4, 0, 40, false);
            for (boolean descending : new boolean[] {false, true}) {
                Range all =
                        new Range(
                                IndexKey.ofInt(10), true, IndexKey.ofInt(20), true, descending, 0);
                var initial = new ArrayList<>(List.of(row(1, 0, 11), row(3, 0, 30), row(4, 0, 40)));
                var latest =
                        new ArrayList<>(
                                List.of(
                                        row(2, 5, 25),
                                        row(3, 0, 30),
                                        row(1, 7, 17),
                                        row(4, 0, 40)));
                if (descending) {
                    java.util.Collections.reverse(initial);
                    java.util.Collections.reverse(latest);
                }
                same(
                        "initial secondary",
                        initial,
                        IndexTestSupport.scan(backend, search(1, all, 0)),
                        true);
                same(
                        "same PK moves between secondary entries",
                        latest,
                        IndexTestSupport.scan(backend, search(1, all, 7)),
                        true);
                same(
                        "secondary limit",
                        latest.subList(0, 2),
                        IndexTestSupport.scan(
                                backend, search(1, all, 7).toBuilder().setLimit(2).build()),
                        true);
            }
        }
    }

    @Test
    public void anIndexDirectoryIsNeverReused() throws Exception {
        var path = temporary.getRoot().toPath().resolve("once");
        VersionedIndexBackend.create(path, ValueKind.LOCATOR).close();
        assertThrows(
                java.io.IOException.class,
                () -> VersionedIndexBackend.create(path, ValueKind.LOCATOR));
    }

    @Test
    public void reopenRejectsUnrecognizedMetadataInsteadOfIgnoringItsSemantics() throws Exception {
        var path = temporary.getRoot().toPath().resolve("unknown-metadata");
        VersionedIndexBackend.create(path, ValueKind.ROW_ID).close();
        try (var store = LocalRocksStore.open(path)) {
            byte[] name = "unsupported_state".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
            byte[] key = java.nio.ByteBuffer.allocate(8 + name.length).putLong(0).put(name).array();
            store.put(key, new byte[] {1});
            store.flush();
        }
        var error =
                assertThrows(
                        java.io.IOException.class,
                        () ->
                                VersionedIndexBackend.reopened(
                                        LocalRocksStore.open(path), ValueKind.ROW_ID));
        assertTrue(error.getMessage(), error.getMessage().contains("Unsupported index metadata"));
    }

    @Test
    public void valueModeStorageTagsStayIndependentOfJavaEnumOrder() throws Exception {
        for (var mode :
                java.util.Map.of(ValueKind.LOCATOR, (byte) 1, ValueKind.ROW_ID, (byte) 2)
                        .entrySet()) {
            var path = temporary.getRoot().toPath().resolve(mode.getKey().name());
            VersionedIndexBackend.create(path, mode.getKey()).close();
            try (var store = LocalRocksStore.open(path)) {
                assertArrayEquals(
                        new byte[] {mode.getValue()},
                        store.get(
                                new byte[] {0, 'v', 'a', 'l', 'u', 'e', '_', 'k', 'i', 'n', 'd'}));
            }
            try (var backend =
                    VersionedIndexBackend.reopened(LocalRocksStore.open(path), mode.getKey())) {
                assertEquals(mode.getKey(), backend.describe().valueKind());
                // The generation fixture keeps its WAL; its description says so.
                assertTrue(backend.describe().wal());
                assertEquals(Acknowledgement.ACK_WAL, backend.describe().writeAck());
            }
        }
    }

    @Test
    public void reopenedIndexKeepsHistoricalValuesAndRefusesAnotherValueKind() throws Exception {
        java.nio.file.Path path = temporary.getRoot().toPath().resolve("reopen");
        try (var backend = VersionedIndexBackend.create(path, ValueKind.ROW_ID)) {
            backend.bind("trace-a");
            backend.bind("trace-a");
            assertThrows(java.io.IOException.class, () -> backend.bind("trace-b"));
            assertThrows(IllegalArgumentException.class, () -> backend.bind(""));
            put(backend, 0, 0, 7, 0, 70, false);
            put(backend, 0, 0, 7, 42, 71, false);
            backend.flush();
            var statistics = backend.statistics();
            assertEquals("N/A", statistics.get("object_requests"));
            assertTrue(statistics.get("rocksdb.stats").toString().contains("Compaction Stats"));
        }
        try (var backend =
                VersionedIndexBackend.reopened(LocalRocksStore.open(path), ValueKind.ROW_ID)) {
            same(
                    "retained old value",
                    List.of(row(7, 0, 70)),
                    IndexTestSupport.scan(backend, search(0, Range.equal(IndexKey.ofInt(7)), 41)),
                    true);
            same(
                    "retained latest value",
                    List.of(row(7, 42, 71)),
                    IndexTestSupport.scan(backend, search(0, Range.equal(IndexKey.ofInt(7)), 42)),
                    true);
            // The binding survives the reopen: the index still refuses another trace.
            backend.bind("trace-a");
            assertThrows(java.io.IOException.class, () -> backend.bind("trace-b"));
            assertEquals(path.toAbsolutePath().toString(), backend.describe().location());
        }
        assertThrows(
                java.io.IOException.class,
                () ->
                        VersionedIndexBackend.reopened(
                                LocalRocksStore.open(path), ValueKind.LOCATOR));
        assertThrows(
                java.io.IOException.class,
                () -> VersionedIndexBackend.create(path, ValueKind.ROW_ID));
    }
}
