package org.sibench.trace;

import static org.junit.Assert.*;
import static org.sibench.trace.IndexOperationTrace.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.IndexStatus;
import org.sibench.adapters.IndexTestSupport;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.VersionedIndexBackend;
import org.sibench.replay.ReplayTestSupport;
import org.sibench.replay.TraceRequests;

public class TransactionVisibilityTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static Operation change(long source, int kind, int key, long row, long ordinal) {
        return write(source, kind, 1, 0, IndexKey.ofInt(key), 1, 0, 0, row)
                .withTransaction(1, ordinal)
                .withWorkUnitId(1)
                .withExpansion(0, 1);
    }

    private static Operation local(long source, int key, long ordinal, long count) {
        return search(
                        source,
                        1,
                        0,
                        Range.equal(IndexKey.ofInt(key)),
                        0,
                        count,
                        TRANSACTION_LOCAL_SEARCH)
                .withTransaction(1, ordinal)
                .withWorkUnitId(1);
    }

    @Test
    public void abortedReadsKeepTheirOwnWritePrefixesWithoutPublishingThoseWrites()
            throws Exception {
        var file = temporary.getRoot().toPath().resolve("local.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            writer.accept(
                    write(0, INSERT, 1, 0, IndexKey.ofInt(1), 0, 0, 0, 10).withExpansion(0, 1));
            writer.accept(transaction(0, TRANSACTION_BEGIN, 1, 1, 0));
            writer.accept(change(1, UPSERT, 2, 20, 1));
            writer.accept(local(2, 2, 1, 1));
            writer.accept(change(3, UPSERT, 2, 30, 2));
            writer.accept(local(4, 2, 2, 1));
            writer.accept(change(5, LOGICAL_DELETE, 1, 10, 3));
            writer.accept(local(6, 1, 3, 0));
            writer.accept(
                    search(
                                    7,
                                    1,
                                    0,
                                    new Range(
                                            IndexKey.ofInt(1),
                                            true,
                                            IndexKey.ofInt(3),
                                            true,
                                            true,
                                            1),
                                    0,
                                    1,
                                    TRANSACTION_LOCAL_SEARCH)
                            .withTransaction(1, 3)
                            .withWorkUnitId(1));
            writer.accept(transaction(0, TRANSACTION_ABORT, 1, 1, 3));
            writer.accept(
                    search(8, 1, 0, Range.equal(IndexKey.ofInt(2)), 0, 0, SNAPSHOT_SEARCH)
                            .withWorkUnitId(2));
            writer.accept(
                    search(9, 1, 0, Range.equal(IndexKey.ofInt(1)), 0, 1, SNAPSHOT_SEARCH)
                            .withWorkUnitId(3));
        }
        var answers = new ArrayList<List<Long>>();
        var requests = new TraceRequests(ValueKind.ROW_ID);
        try (var backend =
                VersionedIndexBackend.create(
                        temporary.getRoot().toPath().resolve("index"), ValueKind.ROW_ID)) {
            ProtoTrace.read(
                    file,
                    writer.sha256(),
                    writer.logicalSha256(),
                    new Consumer() {
                        @Override
                        public void accept(Operation operation) {
                            assertTrue(isControl(operation));
                        }

                        @Override
                        public void accept(
                                org.sibench.adapters.proto.TraceRecord record,
                                List<Operation> views)
                                throws java.io.IOException {
                            if (!record.hasOperation()) return;
                            var operation = views.get(0);
                            var request = requests.forward(record.getOperation(), operation);
                            var response = IndexTestSupport.execute(backend, request);
                            if (request instanceof org.sibench.adapters.proto.GetRequest get
                                    && get.getLocalWritesCount() > 0)
                                assertThrows(
                                        java.io.IOException.class,
                                        () ->
                                                requests.check(
                                                        operation,
                                                        IndexTestSupport.execute(
                                                                backend,
                                                                get.toBuilder()
                                                                        .clearLocalWrites()
                                                                        .build())));
                            assertEquals(response.message(), IndexStatus.OK, response.status());
                            requests.check(operation, response);
                            if (operation.kind() == SEARCH)
                                answers.add(
                                        response.values().stream()
                                                .map(
                                                        value ->
                                                                value.asReadOnlyByteBuffer()
                                                                        .getLong())
                                                .toList());
                        }
                    });
        }
        assertEquals(
                List.of(
                        List.of(20L),
                        List.of(30L),
                        List.of(),
                        List.of(30L),
                        List.of(),
                        List.of(10L)),
                answers);
    }

    @Test
    public void queryGroupsUsePrivateSecondaryEntriesInBothValueModesAcrossEitherOutcome()
            throws Exception {
        for (boolean commit : List.of(false, true))
            for (var mode : ValueKind.values()) {
                var directory = temporary.newFolder().toPath();
                var baseline = directory.resolve("baseline.pb.zst");
                var base = new ProtoTrace.Writer(baseline, true);
                try (base) {
                    IndexMutation.emit(
                            write(0, INSERT, 1, 0, IndexKey.ofInt(1), 0, 11, 1, 10)
                                    .withWorkUnitId(1),
                            java.util.Map.of(),
                            java.util.Map.of(1, IndexKey.ofInt(5)),
                            base);
                }
                var file = directory.resolve("workload.pb.zst");
                var writer = new ProtoTrace.Writer(file, true);
                try (writer) {
                    if (!commit) writer.expectAbort();
                    writer.accept(transaction(0, TRANSACTION_BEGIN, 1, 1, 0));
                    IndexMutation.emit(
                            write(1, UPSERT, 1, BUSINESS_INSERT, IndexKey.ofInt(2), 1, 0, 0, 20)
                                    .withTransaction(1, 1)
                                    .withWorkUnitId(1),
                            java.util.Map.of(),
                            java.util.Map.of(1, IndexKey.ofInt(5)),
                            writer);
                    for (int index = 0; index < 2; index++)
                        writer.accept(
                                search(
                                                2,
                                                1,
                                                index,
                                                Range.equal(IndexKey.ofInt(index == 0 ? 2 : 5)),
                                                null,
                                                0,
                                                1,
                                                TRANSACTION_LOCAL_SEARCH | INTERSECT_GROUP,
                                                index,
                                                2)
                                        .withTransaction(1, 1)
                                        .withWorkUnitId(1));
                    IndexMutation.emit(
                            write(3, UPSERT, 1, BUSINESS_UPDATE, IndexKey.ofInt(2), 1, 33, 3, 30)
                                    .withTransaction(1, 2)
                                    .withWorkUnitId(1),
                            java.util.Map.of(1, IndexKey.ofInt(5)),
                            java.util.Map.of(1, IndexKey.ofInt(7)),
                            writer);
                    writer.accept(local(4, 2, 2, 1));
                    writer.accept(
                            transaction(
                                    0, commit ? TRANSACTION_COMMIT : TRANSACTION_ABORT, 1, 1, 2));
                    writer.accept(
                            search(
                                            5,
                                            1,
                                            0,
                                            Range.equal(IndexKey.ofInt(2)),
                                            1,
                                            commit ? 1 : 0,
                                            SNAPSHOT_SEARCH)
                                    .withWorkUnitId(2));
                }
                var answers = new ArrayList<List<com.google.protobuf.ByteString>>();
                var requests = new TraceRequests(mode);
                try (var backend = VersionedIndexBackend.create(directory.resolve("index"), mode)) {
                    org.sibench.replay.InProcessService.Executor executor =
                            (request, partial) -> {
                                var response = IndexTestSupport.execute(backend, request, partial);
                                if (request instanceof org.sibench.adapters.proto.GetRequest
                                        || request
                                                instanceof org.sibench.adapters.proto.ScanRequest)
                                    answers.add(response.values());
                                return java.util.concurrent.CompletableFuture.completedFuture(
                                        response);
                            };
                    var factory = org.sibench.replay.InProcessService.factory(executor, requests);
                    var config = ReplayTestSupport.fullReplay(true);
                    try (var load =
                            new org.sibench.replay.ReplayProjection(
                                    config,
                                    org.sibench.replay.ReplayProjection.Phase.BASELINE,
                                    factory)) {
                        ProtoTrace.read(baseline, base.sha256(), base.logicalSha256(), load);
                        load.finish();
                    }
                    try (var runtime =
                            new org.sibench.replay.ReplayProjection(
                                    config,
                                    org.sibench.replay.ReplayProjection.Phase.WORKLOAD,
                                    factory)) {
                        ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), runtime);
                        runtime.finish();
                        assertEquals(3L, runtime.describe().get("private_context_reads"));
                    }
                    var value20 =
                            mode == ValueKind.ROW_ID
                                    ? org.sibench.trace.IndexEntry.rowId(20)
                                    : org.sibench.trace.IndexEntry.locator(0, 0);
                    var value30 =
                            mode == ValueKind.ROW_ID
                                    ? org.sibench.trace.IndexEntry.rowId(30)
                                    : org.sibench.trace.IndexEntry.locator(33, 3);
                    var value10 =
                            mode == ValueKind.ROW_ID
                                    ? org.sibench.trace.IndexEntry.rowId(10)
                                    : org.sibench.trace.IndexEntry.locator(11, 1);
                    assertEquals(
                            List.of(
                                    List.of(value20),
                                    List.of(value10, value20),
                                    List.of(value30),
                                    commit ? List.of(value30) : List.of()),
                            answers);
                    try (var oracle = new IndexReferenceReplay(mode == ValueKind.ROW_ID, true)) {
                        ProtoTrace.read(
                                baseline,
                                base.sha256(),
                                base.logicalSha256(),
                                operation -> {
                                    if (!isControl(operation)) oracle.acceptCommitted(operation);
                                });
                        ProtoTrace.read(
                                file,
                                writer.sha256(),
                                writer.logicalSha256(),
                                operation -> {
                                    if (!isControl(operation)) oracle.acceptCommitted(operation);
                                });
                        assertEquals(3, oracle.queries());
                    }
                }
            }
    }

    @Test
    public void rollbackRetainsCompletedReadsAtTheirIndividualSnapshots() throws Exception {
        for (boolean knownAbort : List.of(false, true)) {
            var file = temporary.getRoot().toPath().resolve("snapshots-" + knownAbort + ".pb.zst");
            var writer = new ProtoTrace.Writer(file, true);
            try (writer) {
                writer.accept(transaction(0, TRANSACTION_BEGIN, 1, 1, 0));
                writer.accept(
                        write(1, UPSERT, 1, BUSINESS_INSERT, IndexKey.ofInt(2), 1, 0, 0, 20)
                                .withTransaction(1, 1)
                                .withWorkUnitId(1)
                                .withExpansion(0, 1));
                writer.accept(transaction(0, TRANSACTION_COMMIT, 1, 1, 1));
                if (knownAbort) writer.expectAbort();
                writer.accept(transaction(0, TRANSACTION_BEGIN, 2, 2, 0));
                writer.accept(
                        search(2, 1, 0, Range.equal(IndexKey.ofInt(2)), 0, 0, SNAPSHOT_SEARCH)
                                .withTransaction(2, 0)
                                .withWorkUnitId(2));
                writer.accept(
                        search(3, 1, 0, Range.equal(IndexKey.ofInt(2)), 1, 1, SNAPSHOT_SEARCH)
                                .withTransaction(2, 0)
                                .withWorkUnitId(3));
                writer.accept(transaction(0, TRANSACTION_ABORT, 2, 2, 0));
            }
            var decoded = new ArrayList<Operation>();
            ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add);
            var reads = decoded.stream().filter(o -> o.kind() == SEARCH).toList();
            assertEquals(List.of(0L, 1L), reads.stream().map(Operation::readTimestamp).toList());
            assertEquals(List.of(0L, 1L), reads.stream().map(Operation::expectedCount).toList());
            assertEquals(List.of(2L, 3L), reads.stream().map(Operation::workUnitId).toList());
            assertTrue(
                    reads.stream()
                            .allMatch(o -> o.transactionId() == 0 && o.mutationOrdinal() == 0));
            assertEquals(1, writer.lastCommittedVersion());
            try (var oracle = new IndexReferenceReplay(true, true)) {
                for (var operation : decoded)
                    if (!isControl(operation)) oracle.acceptCommitted(operation);
                assertEquals(2, oracle.queries());
            }
        }
    }

    @Test
    public void sourceSnapshotContextCanSelectAnEarlierWriteOrExcludeAllWrites() throws Exception {
        for (boolean commit : List.of(false, true)) {
            var file = temporary.getRoot().toPath().resolve("command-" + commit + ".pb.zst");
            var writer = new ProtoTrace.Writer(file, true);
            var put =
                    write(1, UPSERT, 1, BUSINESS_INSERT, IndexKey.ofInt(2), 1, 0, 0, 20)
                            .withTransaction(1, 1)
                            .withWorkUnitId(1)
                            .withExpansion(0, 1);
            try (writer) {
                writer.accept(transaction(0, TRANSACTION_BEGIN, 1, 1, 0));
                writer.accept(put);
                writer.accept(
                        write(1, LOGICAL_DELETE, 1, 0, IndexKey.ofInt(2), 1, 0, 0, 20)
                                .withTransaction(1, 2)
                                .withWorkUnitId(1)
                                .withExpansion(0, 1));
                writer.accept(
                        search(2, 1, 0, Range.equal(IndexKey.ofInt(2)), 0, 1, SNAPSHOT_SEARCH)
                                .withTransaction(1, 2)
                                .withWorkUnitId(2)
                                .withLocalWrites(List.of(privateWrite(put))));
                writer.accept(
                        search(3, 1, 0, Range.equal(IndexKey.ofInt(2)), 0, 0, SNAPSHOT_SEARCH)
                                .withTransaction(1, 2)
                                .withWorkUnitId(2));
                writer.accept(
                        transaction(0, commit ? TRANSACTION_COMMIT : TRANSACTION_ABORT, 1, 1, 2));
            }
            var decoded = new ArrayList<Operation>();
            ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add);
            var reads = decoded.stream().filter(o -> o.kind() == SEARCH).toList();
            assertEquals(20, reads.get(0).localWrites().get(0).rowId());
            assertTrue(reads.get(1).localWrites().isEmpty());
            try (var oracle = new IndexReferenceReplay(true, true)) {
                for (var operation : decoded)
                    if (!isControl(operation)) oracle.acceptCommitted(operation);
                assertEquals(2, oracle.queries());
            }
            try (var oracle = new IndexReferenceReplay(true, true)) {
                assertThrows(
                        IOException.class,
                        () -> oracle.acceptCommitted(reads.get(0).withLocalWrites(List.of())));
            }
        }
    }

    @Test
    public void privateWritesCannotHideAnUnavailableCommittedSnapshot() throws Exception {
        for (boolean knownAbort : List.of(false, true)) {
            var writer =
                    new ProtoTrace.Writer(
                            temporary
                                    .getRoot()
                                    .toPath()
                                    .resolve("future-local-" + knownAbort + ".pb.zst"),
                            true);
            try {
                if (knownAbort) writer.expectAbort();
                writer.accept(transaction(0, TRANSACTION_BEGIN, 2, 2, 0));
                writer.accept(
                        write(1, UPSERT, 1, 0, IndexKey.ofInt(2), 2, 0, 0, 20)
                                .withTransaction(2, 1)
                                .withWorkUnitId(1)
                                .withExpansion(0, 1));
                var failure =
                        assertThrows(
                                IOException.class,
                                () ->
                                        writer.accept(
                                                search(
                                                                2,
                                                                1,
                                                                0,
                                                                Range.equal(IndexKey.ofInt(2)),
                                                                1,
                                                                1,
                                                                TRANSACTION_LOCAL_SEARCH)
                                                        .withTransaction(2, 1)
                                                        .withWorkUnitId(1)));
                assertTrue(failure.getMessage().contains("available source snapshot"));
            } finally {
                assertThrows(IOException.class, writer::close);
            }
        }
    }
}
