package org.sibench.trace;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexOperationTrace.Operation;

public class ProtoTraceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void prefixReadRejectsAReplacedBlockBeforeDeliveringOperations() throws Exception {
        Path directory = temporary.getRoot().toPath();
        Path workload = directory.resolve("workload.pb.zst");
        var original = writeSearch(workload, 42);
        var manifest =
                new com.google.gson.Gson()
                        .toJsonTree(
                                Map.of(
                                        "proto_files",
                                                Map.of("workload", ProtoTrace.file(original)),
                                        "workload_trace_sha256",
                                                ProtoTrace.identity(original.logicalSha256(), 1)))
                        .getAsJsonObject();
        var source = ProtoTrace.source(directory, manifest, "workload", true);
        assertEquals(1, source.read(operation -> {}));
        assertEquals(1, source.read(operation -> {}));

        Path replacement = directory.resolve("replacement.pb.zst");
        var changed = writeSearch(replacement, 43);
        ProtoTrace.read(replacement, changed.sha256(), changed.logicalSha256(), operation -> {});
        Files.move(replacement, workload, StandardCopyOption.REPLACE_EXISTING);
        var failure =
                assertThrows(
                        IOException.class,
                        () ->
                                source.read(
                                        operation ->
                                                fail(
                                                        "An unchecked block reached the prefix consumer")));
        assertTrue(failure.getMessage().contains("block differs from preflight"));
    }

    private static ProtoTrace.Writer writeSearch(Path path, int key) throws IOException {
        var writer = new ProtoTrace.Writer(path, true);
        try (writer) {
            writer.accept(
                    IndexOperationTrace.search(
                                    1,
                                    1,
                                    0,
                                    IndexOperationTrace.Range.equal(IndexKey.ofInt(key)),
                                    0,
                                    1,
                                    IndexOperationTrace.SNAPSHOT_SEARCH)
                            .withWorkUnitId(1));
        }
        return writer;
    }

    @Test
    public void closeFailureCannotReplaceTheUnfinishedSourceError() throws Exception {
        var writer =
                new ProtoTrace.Writer(
                        temporary.getRoot().toPath().resolve("close-error.pb.zst"), true);
        writer.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        var field = writer.getClass().getDeclaredField("output");
        field.setAccessible(true);
        var output = (java.io.DataOutputStream) field.get(writer);
        field.set(
                writer,
                new java.io.DataOutputStream(output) {
                    @Override
                    public void close() throws IOException {
                        super.close();
                        throw new IOException("injected close failure");
                    }
                });
        var failure = assertThrows(IOException.class, writer::close);
        assertTrue(failure.getMessage().contains("Incomplete source"));
        assertEquals("injected close failure", failure.getSuppressed()[0].getMessage());
        assertThrows(IllegalStateException.class, writer::sha256);
    }

    @Test
    public void operationRecordOwnsMetadataAndReusesRpcPayload() throws Exception {
        var get =
                GetRequest.newBuilder()
                        .setKey(
                                ByteString.copyFrom(
                                        HexFormat.of()
                                                .parseHex(
                                                        "00000001000000000180"
                                                                + "00ff".repeat(6)
                                                                + "2a0000")))
                        .build();
        var metadata =
                TraceMetadata.newBuilder()
                        .setSourceEvent(7)
                        .setWorkUnitId(3)
                        .setExpectedCount(1)
                        .build();
        var operation = new java.io.ByteArrayOutputStream();
        var fields = com.google.protobuf.CodedOutputStream.newInstance(operation);
        fields.writeMessage(1, get);
        fields.writeMessage(6, metadata);
        fields.flush();
        var record = new java.io.ByteArrayOutputStream();
        var envelope = com.google.protobuf.CodedOutputStream.newInstance(record);
        envelope.writeByteArray(2, operation.toByteArray());
        envelope.flush();
        var bytes = new java.io.ByteArrayOutputStream();
        var framedMessage = com.google.protobuf.CodedOutputStream.newInstance(bytes);
        framedMessage.writeUInt32NoTag(record.size());
        framedMessage.writeRawBytes(record.toByteArray());
        framedMessage.flush();
        Path file = temporary.newFile().toPath();
        framed(file, bytes.toByteArray(), 1);
        var decoded = new ArrayList<Operation>();
        ProtoTrace.read(file, null, null, decoded::add);
        var expected =
                IndexOperationTrace.search(
                                7,
                                1,
                                0,
                                IndexOperationTrace.Range.equal(IndexKey.ofInt(42)),
                                0,
                                1,
                                IndexOperationTrace.SNAPSHOT_SEARCH)
                        .withWorkUnitId(3);
        assertEquals(List.of(expected), decoded);
        var writer =
                new ProtoTrace.Writer(
                        temporary.getRoot().toPath().resolve("operation-get.pb.zst"), true);
        try (writer) {
            writer.accept(expected);
        }
        assertEquals(
                HexFormat.of()
                        .formatHex(org.sibench.config.Digests.digest().digest(bytes.toByteArray())),
                writer.logicalSha256());
    }

    @Test
    public void emptyTransactionMetadataHasAnIndependentEncodingAndZeroRequests() throws Exception {
        // One length-prefixed metadata record: field 1 message, commit version 7, request count 0.
        byte[] plain = HexFormat.of().parseHex("040a020807");
        Path file = temporary.newFile().toPath();
        framed(file, plain, 1);
        var expected =
                List.of(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_BEGIN, 7, 7, 0),
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_COMMIT, 7, 7, 0));
        var decoded = new ArrayList<Operation>();
        assertEquals(0, ProtoTrace.read(file, null, null, decoded::add));
        assertEquals(expected, decoded);
        var writer =
                new ProtoTrace.Writer(
                        temporary.getRoot().toPath().resolve("transaction-boundaries.pb.zst"),
                        true);
        try (writer) {
            for (var operation : expected) writer.accept(operation);
        }
        assertEquals(0, writer.count());
        assertEquals(1L, writer.statistics().get("committed_transactions"));
        assertEquals(1L, writer.statistics().get("file_records"));
        assertEquals(
                HexFormat.of().formatHex(org.sibench.config.Digests.digest().digest(plain)),
                writer.logicalSha256());

        // Missing entry/version, a version above int64, unsupported nested fields and scalar
        // controls.
        for (String invalid :
                List.of(
                        "00",
                        "020a00",
                        "0d0a0b08ffffffffffffffffff01",
                        "040a021801",
                        "020807",
                        "021807")) {
            framed(file, HexFormat.of().parseHex(invalid), 1);
            assertThrows(
                    IOException.class, () -> ProtoTrace.read(file, null, null, ignored -> fail()));
        }
    }

    @Test
    public void decodingRejectsMissingValuesAndUnknownNestedFieldsBeforeLosingTheirPresence()
            throws Exception {
        var unknown =
                com.google.protobuf.UnknownFieldSet.newBuilder()
                        .addField(
                                99,
                                com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                        .addVarint(1)
                                        .build())
                        .build();
        var key = new IndexEntry(1, 0, null, IndexKey.ofInt(1)).bytes();
        var write = PutRequest.newBuilder().setKey(key).setValue(IndexEntry.rowId(0)).build();
        var metadata = TraceMetadata.newBuilder().setSourceEvent(1).setWorkUnitId(1).build();
        var valid = TraceOperation.newBuilder().setPut(write).setMetadata(metadata).build();
        var cases = new LinkedHashMap<String, TraceOperation>();
        cases.put("empty operation", TraceOperation.getDefaultInstance());
        cases.put("missing request", TraceOperation.newBuilder().setMetadata(metadata).build());
        cases.put("missing metadata", valid.toBuilder().clearMetadata().build());
        cases.put("unknown operation", valid.toBuilder().setUnknownFields(unknown).build());
        cases.put(
                "missing RowID", valid.toBuilder().setPut(write.toBuilder().clearValue()).build());
        cases.put(
                "unknown put",
                valid.toBuilder().setPut(write.toBuilder().setUnknownFields(unknown)).build());
        cases.put(
                "invalid key",
                valid.toBuilder().setPut(write.toBuilder().setKey(ByteString.EMPTY)).build());
        cases.put(
                "invalid RowID",
                valid.toBuilder()
                        .setPut(write.toBuilder().setValue(ByteString.copyFromUtf8("x")))
                        .build());
        cases.put(
                "unknown metadata",
                valid.toBuilder()
                        .setMetadata(metadata.toBuilder().setUnknownFields(unknown))
                        .build());
        cases.put(
                "unknown scan",
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .setScan(ScanRequest.newBuilder().setUnknownFields(unknown))
                        .build());
        cases.put(
                "unknown get",
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .setGet(GetRequest.newBuilder().setKey(key).setUnknownFields(unknown))
                        .build());
        var accepted = new ArrayList<String>();
        for (var entry : cases.entrySet()) {
            var file = temporary.getRoot().toPath().resolve(entry.getKey() + ".pb.zst");
            unchecked(
                    file, List.of(TraceRecord.newBuilder().setOperation(entry.getValue()).build()));
            try {
                ProtoTrace.read(file, null, null, ignored -> {});
                accepted.add(entry.getKey());
            } catch (IOException expected) {
            }
        }
        assertEquals("Malformed nested messages were silently projected", List.of(), accepted);
        var zero = temporary.getRoot().toPath().resolve("valid-zero.pb.zst");
        unchecked(zero, List.of(TraceRecord.newBuilder().setOperation(valid).build()));
        var decoded = new ArrayList<Operation>();
        ProtoTrace.read(zero, null, null, decoded::add);
        assertEquals(0, decoded.get(0).rowId());
    }

    @Test
    public void logicalDigestMatchesHandSpecifiedMessageAndRejectsDifferentValidTrace()
            throws Exception {
        Path file = temporary.getRoot().toPath().resolve("identity.pb.zst");
        var operation =
                IndexOperationTrace.write(
                                1,
                                IndexOperationTrace.INSERT,
                                1,
                                0,
                                IndexKey.ofInt(42),
                                0,
                                7,
                                0,
                                11)
                        .withWorkUnitId(1);
        var data =
                TraceOperation.newBuilder()
                        .setMetadata(
                                TraceMetadata.newBuilder()
                                        .setSourceEvent(1)
                                        .setWorkUnitId(1)
                                        .setLocator(
                                                ByteString.copyFrom(
                                                        HexFormat.of()
                                                                .parseHex(
                                                                        "00000000000000070000000000000000"))))
                        .setPut(
                                PutRequest.newBuilder()
                                        .setKey(
                                                ByteString.copyFrom(
                                                        HexFormat.of()
                                                                .parseHex(
                                                                        "00000001000000000180"
                                                                                + "00ff".repeat(6)
                                                                                + "2a0000")))
                                        .setValue(
                                                ByteString.copyFrom(
                                                        HexFormat.of()
                                                                .parseHex("000000000000000b"))))
                        .build();
        var expected = TraceRecord.newBuilder().setOperation(data).build();
        var plain = new java.io.ByteArrayOutputStream();
        expected.writeDelimitedTo(plain);
        String digest =
                HexFormat.of()
                        .formatHex(org.sibench.config.Digests.digest().digest(plain.toByteArray()));
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            writer.accept(operation);
        }
        assertEquals(digest, writer.logicalSha256());
        var decoded = new ArrayList<Operation>();
        assertEquals(1, ProtoTrace.read(file, writer.sha256(), digest, decoded::add));
        assertEquals(List.of(operation), decoded);
        Files.delete(file);
        try (var different = new ProtoTrace.Writer(file, true)) {
            different.accept(operation.withWorkUnitId(2));
        }
        assertTrue(
                assertThrows(
                                IOException.class,
                                () -> ProtoTrace.read(file, null, digest, ignored -> {}))
                        .getMessage()
                        .contains("logical digest mismatch"));
    }

    private static Operation write(int kind, long rowId, long version, long ordinal) {
        return IndexOperationTrace.write(
                        12,
                        kind,
                        1,
                        0,
                        IndexKey.ofInt(1),
                        version,
                        kind == IndexOperationTrace.LOGICAL_DELETE ? 0 : 7,
                        0,
                        rowId)
                .withTransaction(version == 0 ? 0 : 1, ordinal)
                .withWorkUnitId(1);
    }

    @Test
    public void allSourceTransactionsWaitForCommitAndBoundTheirBuffer() throws Exception {
        Path file = temporary.getRoot().toPath().resolve("read-only.pb.zst");
        var search =
                IndexOperationTrace.search(
                                2,
                                1,
                                0,
                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                0,
                                0,
                                0)
                        .withTransaction(1, 0)
                        .withWorkUnitId(1);
        int searches = ProtoTrace.MAX_TRANSACTION_OPERATIONS;
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
            for (int i = 0; i < searches; i++) writer.accept(search);
            assertEquals(0, writer.count());
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 0));
        }
        long[] read = {0};
        ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), operation -> read[0]++);
        assertEquals(searches + 2, read[0]);
        var readOnly =
                new ProtoTrace.Writer(file.resolveSibling("read-only-overflow.pb.zst"), true);
        readOnly.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        for (int i = 0; i < searches; i++) readOnly.accept(search);
        assertThrows(IOException.class, () -> readOnly.accept(search));
        assertThrows(IOException.class, readOnly::close);
        var buffered = new ProtoTrace.Writer(file.resolveSibling("buffered.pb.zst"), true);
        buffered.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        buffered.accept(write(IndexOperationTrace.UPSERT, 1, 1, 1).withExpansion(0, 1));
        var after =
                IndexOperationTrace.search(
                                13,
                                1,
                                0,
                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                0,
                                0,
                                0)
                        .withTransaction(1, 1)
                        .withWorkUnitId(1);
        assertTrue(
                assertThrows(
                                IOException.class,
                                () -> {
                                    for (int i = 0; i < ProtoTrace.MAX_TRANSACTION_OPERATIONS; i++)
                                        buffered.accept(after);
                                })
                        .getMessage()
                        .contains("operation buffer limit"));
        assertThrows(IOException.class, buffered::close);
    }

    @Test
    public void countsEachSearchMemberWithoutSplittingItsRequestOrBudgetBoundary()
            throws Exception {
        Path file = temporary.getRoot().toPath().resolve("primitive-count.pb.zst");
        var budget = new RecordingBudget();
        var writer = new ProtoTrace.Writer(file, false, budget);
        try (writer) {
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
            for (int ordinal = 1; ordinal <= 2; ordinal++) {
                writer.accept(
                        IndexOperationTrace.write(
                                        ordinal,
                                        IndexOperationTrace.UPSERT,
                                        1,
                                        0,
                                        IndexKey.ofInt(ordinal),
                                        1,
                                        7,
                                        ordinal,
                                        ordinal)
                                .withTransaction(1, ordinal)
                                .withWorkUnitId(1)
                                .withExpansion(0, 1));
            }
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 2));
            for (int member = 0; member < 3; member++) {
                writer.accept(
                        IndexOperationTrace.search(
                                        13,
                                        1,
                                        0,
                                        IndexOperationTrace.Range.equal(IndexKey.ofInt(member + 1)),
                                        null,
                                        1,
                                        2,
                                        IndexOperationTrace.UNION_GROUP,
                                        member,
                                        3)
                                .withWorkUnitId(2));
                if (member < 2) {
                    assertEquals(2, budget.total());
                }
            }
        }
        // Two writes and three searches are five operations, although the searches share one
        // request.
        assertEquals(5L, writer.statistics().get("effective_requests"));
        assertEquals(
                Map.of("put", 2L, "union_query", 1L), writer.statistics().get("request_types"));
        assertEquals(1L, writer.statistics().get("committed_transactions"));
        assertEquals(4L, writer.statistics().get("file_records"));
        assertEquals(5, writer.count());
        assertEquals(
                5, ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), ignored -> {}));
        assertEquals(5, budget.total());
    }

    @Test
    public void capturedAbortStreamsMoreThanAMillionReadsWithoutBuffering() throws Exception {
        var writer =
                new ProtoTrace.Writer(
                        temporary.getRoot().toPath().resolve("large-abort.pb.zst"), true);
        var search =
                IndexOperationTrace.search(
                                2,
                                1,
                                0,
                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                0,
                                0,
                                0)
                        .withTransaction(1, 0)
                        .withWorkUnitId(1);
        int count = ProtoTrace.MAX_TRANSACTION_OPERATIONS + 1;
        try (writer) {
            writer.expectAbort();
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
            for (int i = 0; i < count; i++) writer.accept(search);
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_ABORT, 1, 1, 0));
            // The known outcome applies to exactly one source transaction.
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 2, 2, 0));
            writer.accept(
                    IndexOperationTrace.search(
                                    3,
                                    1,
                                    0,
                                    IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                    0,
                                    0,
                                    IndexOperationTrace.SNAPSHOT_SEARCH)
                            .withTransaction(2, 0)
                            .withWorkUnitId(2));
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 2, 2, 0));
        }
        assertEquals(count + 1L, writer.count());
        var statistics = (Map<?, ?>) writer.statistics().get("source_projection");
        assertEquals((long) count, statistics.get("retained_rollback_search_members"));
        assertEquals(1L, statistics.get("peak_buffered_operations"));
        assertEquals(1L, statistics.get("aborted_transactions"));
    }

    @Test
    public void capturedAbortStillRejectsInvalidFactsAndContradictoryOutcomes() throws Exception {
        var begin =
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0);
        var future =
                new CommittedOperations(
                        operation -> fail("Invalid source operations must not be exported"),
                        (version, operations) -> fail("Invalid transaction"));
        future.expectAbort();
        future.accept(begin);
        assertThrows(
                IOException.class,
                () ->
                        future.accept(
                                IndexOperationTrace.search(
                                                1,
                                                1,
                                                0,
                                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                                1,
                                                0,
                                                IndexOperationTrace.SNAPSHOT_SEARCH)
                                        .withTransaction(1, 0)));
        var expansion =
                new CommittedOperations(
                        operation -> fail("Invalid source operations must not be exported"),
                        (version, operations) -> fail("Invalid transaction"));
        expansion.expectAbort();
        expansion.accept(begin);
        expansion.accept(write(IndexOperationTrace.UPSERT, 2, 1, 1).withExpansion(0, 2));
        assertThrows(
                IOException.class,
                () ->
                        expansion.accept(
                                IndexOperationTrace.transaction(
                                        0, IndexOperationTrace.TRANSACTION_ABORT, 1, 1, 1)));
        var outcome =
                new CommittedOperations(
                        operation -> fail("Invalid source operations must not be exported"),
                        (version, operations) -> fail("Invalid transaction"));
        outcome.expectAbort();
        assertThrows(IOException.class, outcome::expectAbort);
        assertThrows(IOException.class, outcome::finish);
        outcome.accept(begin);
        assertThrows(IOException.class, outcome::expectAbort);
        assertThrows(
                IOException.class,
                () ->
                        outcome.accept(
                                IndexOperationTrace.transaction(
                                        0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 0)));
    }

    @Test
    public void primaryExportKeepsTransactionsAndWholeGroupsWithSeparateCounts() throws Exception {
        for (boolean secondary : List.of(false, true)) {
            Path file = temporary.getRoot().toPath().resolve("scope-" + secondary + ".pb.zst");
            var budget = new RecordingBudget();
            var writer = new ProtoTrace.Writer(file, secondary, budget);
            try (writer) {
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
                for (int i = 0; i < 2; i++)
                    writer.accept(
                            IndexOperationTrace.search(
                                            11,
                                            1,
                                            i,
                                            IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                            null,
                                            0,
                                            1,
                                            IndexOperationTrace.UNION_GROUP
                                                    | IndexOperationTrace.SNAPSHOT_SEARCH,
                                            i,
                                            2)
                                    .withTransaction(1, 0)
                                    .withWorkUnitId(1));
                IndexMutation.emit(
                        write(IndexOperationTrace.UPSERT, 1, 1, 1),
                        Map.of(1, IndexKey.ofInt(2)),
                        Map.of(1, IndexKey.ofInt(3)),
                        writer);
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 1));
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_BEGIN, 2, 2, 0));
                writer.accept(
                        IndexOperationTrace.search(
                                        15,
                                        1,
                                        1,
                                        IndexOperationTrace.Range.equal(IndexKey.ofInt(3)),
                                        1,
                                        1,
                                        IndexOperationTrace.SNAPSHOT_SEARCH)
                                .withTransaction(2, 0)
                                .withWorkUnitId(2));
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_ABORT, 2, 2, 0));
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_BEGIN, 3, 3, 0));
                for (int i = 0; i < 2; i++)
                    writer.accept(
                            IndexOperationTrace.search(
                                            16,
                                            1,
                                            0,
                                            IndexOperationTrace.Range.equal(IndexKey.ofInt(i + 1)),
                                            null,
                                            2,
                                            1,
                                            IndexOperationTrace.UNION_GROUP
                                                    | IndexOperationTrace.SNAPSHOT_SEARCH,
                                            i,
                                            2)
                                    .withTransaction(3, 0)
                                    .withWorkUnitId(3));
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_COMMIT, 3, 3, 0));
            }
            assertEquals(secondary ? 8 : 3, budget.total());
            var decoded = new ArrayList<Operation>();
            assertEquals(
                    secondary ? 8 : 3,
                    ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add));
            assertEquals(secondary ? 8 : 3, writer.count());
            assertEquals(Files.size(file), writer.bytesWritten());
            var stats = writer.statistics();
            assertEquals(secondary ? 8L : 3L, stats.get("effective_requests"));
            assertEquals(secondary ? 4L : 3L, stats.get("primary_entries"));
            assertEquals(secondary ? 4L : 0L, stats.get("secondary_entries"));
            assertEquals(
                    Map.of(
                            "primary",
                            Map.of("get", secondary ? 3L : 2L, "put", 1L),
                            "secondary",
                            secondary ? Map.of("scan", 2L, "put", 1L, "delete", 1L) : Map.of()),
                    stats.get("index_operations"));
            assertEquals(2L, stats.get("committed_transactions"));
            assertEquals(
                    secondary
                            ? Map.of("put", 2L, "delete", 1L, "union_query", 2L, "scan", 1L)
                            : Map.of("put", 1L, "union_query", 1L),
                    stats.get("request_types"));
            if (!secondary) {
                assertTrue(decoded.stream().allMatch(o -> o.index() == 0));
                assertEquals(1, decoded.get(1).expansionSize());
                assertTrue(
                        decoded.stream()
                                .noneMatch(
                                        o ->
                                                (o.flags()
                                                                & IndexOperationTrace
                                                                        .TRANSACTION_LOCAL_SEARCH)
                                                        != 0));
                assertTrue(
                        decoded.stream()
                                .noneMatch(o -> o.kind() == IndexOperationTrace.TRANSACTION_ABORT));
            }
        }
    }

    @Test
    public void limitedSearchCanExhaustItsRangeBeforeTheLimit() throws Exception {
        var original =
                List.of(
                        write(IndexOperationTrace.INSERT, 1, 0, 0).withExpansion(0, 1),
                        IndexOperationTrace.search(
                                21,
                                1,
                                0,
                                new IndexOperationTrace.Range(
                                        IndexKey.ofInt(1), true, null, false, false, 3),
                                0,
                                1,
                                IndexOperationTrace.SNAPSHOT_SEARCH),
                        IndexOperationTrace.search(
                                22,
                                1,
                                0,
                                new IndexOperationTrace.Range(
                                        IndexKey.ofInt(2), true, null, false, false, 3),
                                0,
                                0,
                                IndexOperationTrace.SNAPSHOT_SEARCH));
        Path file = temporary.getRoot().toPath().resolve("short-scans.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            for (var operation : original) writer.accept(operation);
        }
        var decoded = new ArrayList<Operation>();
        ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add);
        assertEquals(original, decoded);
        try (var model =
                new IndexReferenceReplay(
                        true, true, new IndexReferenceReplay.Settings(null, 1, 1, 1024))) {
            for (var operation : decoded) model.accept(operation);
        }
    }

    @Test
    public void committedRequestsPreserveGroupsLocatorsAndFinalDeleteReinsertIdentity()
            throws Exception {
        Path file = temporary.getRoot().toPath().resolve("trace.pb.zst");
        var original = new ArrayList<Operation>();
        original.add(write(IndexOperationTrace.INSERT, 1, 0, 0).withExpansion(0, 1));
        original.add(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        original.add(write(IndexOperationTrace.LOGICAL_DELETE, 1, 1, 1).withExpansion(0, 1));
        original.add(write(IndexOperationTrace.UPSERT, 2, 1, 2).withExpansion(0, 1));
        original.add(
                IndexOperationTrace.transaction(
                        0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 2));
        for (int i = 0; i < 2; i++)
            original.add(
                    IndexOperationTrace.search(
                                    15,
                                    1,
                                    0,
                                    IndexOperationTrace.Range.equal(IndexKey.ofInt(i + 1)),
                                    null,
                                    1,
                                    1,
                                    IndexOperationTrace.UNION_GROUP
                                            | IndexOperationTrace.SNAPSHOT_SEARCH,
                                    i,
                                    2)
                            .withWorkUnitId(2));
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            for (Operation operation : original) writer.accept(operation);
        }
        var decoded = new ArrayList<Operation>();
        assertEquals(
                4, ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add));
        assertEquals(
                List.of(
                        original.get(0),
                        original.get(1),
                        original.get(3),
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 0),
                        original.get(5),
                        original.get(6)),
                decoded);
        try (var model =
                new IndexReferenceReplay(
                        true, true, new IndexReferenceReplay.Settings(null, 1, 1, 1024))) {
            for (Operation operation : decoded)
                if (!IndexOperationTrace.isControl(operation)) model.accept(operation);
            assertEquals(1, model.lookupPrimary(1, IndexKey.ofInt(1), 0).value());
            assertEquals(2, model.lookupPrimary(1, IndexKey.ofInt(1), 1).value());
        }
    }

    @Test
    public void onlyFinalPhysicalWritesSurviveRepeatedPrimaryAndSecondaryUpdates()
            throws Exception {
        var file = temporary.getRoot().toPath().resolve("net-state.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
            IndexMutation.emit(
                    write(IndexOperationTrace.UPSERT, 2, 1, 1),
                    Map.of(1, IndexKey.ofInt(10)),
                    Map.of(1, IndexKey.ofInt(20)),
                    writer);
            IndexMutation.emit(
                    write(IndexOperationTrace.UPSERT, 3, 1, 2),
                    Map.of(1, IndexKey.ofInt(20)),
                    Map.of(1, IndexKey.ofInt(30)),
                    writer);
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_COMMIT, 1, 1, 2));
        }
        var decoded = new ArrayList<Operation>();
        assertEquals(
                4, ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add));
        var writes = decoded.stream().filter(IndexOperationTrace::isMutation).toList();
        assertEquals(4, writes.size());
        assertEquals(1, writes.stream().filter(o -> o.index() == 0).count());
        assertEquals(
                3, writes.stream().filter(o -> o.index() == 0).findFirst().orElseThrow().rowId());
        assertEquals(
                Set.of(IndexKey.ofInt(10), IndexKey.ofInt(20)),
                writes.stream()
                        .filter(o -> o.kind() == IndexOperationTrace.LOGICAL_DELETE)
                        .map(Operation::indexedValue)
                        .collect(java.util.stream.Collectors.toSet()));
        assertEquals(
                List.of(IndexKey.ofInt(30)),
                writes.stream()
                        .filter(o -> o.index() == 1 && o.kind() == IndexOperationTrace.UPSERT)
                        .map(Operation::indexedValue)
                        .toList());
        assertTrue(
                writes.stream()
                        .allMatch(o -> o.expansionPosition() == 0 && o.expansionSize() == 1));
        assertEquals(4L, writer.statistics().get("effective_requests"));
        assertEquals(
                2L,
                ((Map<?, ?>) writer.statistics().get("source_projection")).get("coalesced_writes"));
        assertEquals(0, decoded.get(decoded.size() - 1).expectedCount());
        try (var raw = new IndexReferenceReplay(true, true);
                var committed = new IndexReferenceReplay(true, true)) {
            var baseline = write(IndexOperationTrace.INSERT, 1, 0, 0);
            IndexMutation.emit(baseline, Map.of(), Map.of(1, IndexKey.ofInt(10)), raw::accept);
            IndexMutation.emit(
                    baseline, Map.of(), Map.of(1, IndexKey.ofInt(10)), committed::acceptCommitted);
            for (Operation operation : writes) committed.acceptCommitted(operation);
            assertEquals(3, committed.lookupPrimary(1, IndexKey.ofInt(1), 1).value());
            assertTrue(
                    committed
                            .search(1, 1, IndexOperationTrace.Range.equal(IndexKey.ofInt(20)), 1)
                            .isEmpty());
            assertEquals(
                    3,
                    committed
                            .search(1, 1, IndexOperationTrace.Range.equal(IndexKey.ofInt(30)), 1)
                            .get(0)
                            .value());
            assertTrue(
                    assertThrows(
                                    IOException.class,
                                    () -> {
                                        for (Operation operation : writes) raw.accept(operation);
                                    })
                            .getMessage()
                            .contains("Deletion of absent index entry"));
        }
    }

    @Test
    public void interleavedSupersededWritesLeaveFinalWritesInTheirLastSourceOrder()
            throws Exception {
        // Keys 1,2,1,3,2: the survivors are ordinals 3, 4 and 5, in that order.
        int[] keys = {1, 2, 1, 3, 2};
        for (int outcome = 0; outcome < 3; outcome++) {
            boolean aborted = outcome != 0;
            Path file = temporary.getRoot().toPath().resolve("superseded-" + outcome + ".pb.zst");
            var writer = new ProtoTrace.Writer(file, true);
            try (writer) {
                if (outcome == 2) writer.expectAbort();
                writer.accept(
                        IndexOperationTrace.transaction(
                                0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
                for (int i = 0; i < keys.length; i++)
                    writer.accept(
                            IndexOperationTrace.write(
                                            10 + i,
                                            IndexOperationTrace.UPSERT,
                                            1,
                                            0,
                                            IndexKey.ofInt(keys[i]),
                                            1,
                                            7,
                                            i,
                                            100 + i)
                                    .withTransaction(1, i + 1)
                                    .withWorkUnitId(1)
                                    .withExpansion(0, 1));
                writer.accept(
                        IndexOperationTrace.transaction(
                                0,
                                aborted
                                        ? IndexOperationTrace.TRANSACTION_ABORT
                                        : IndexOperationTrace.TRANSACTION_COMMIT,
                                1,
                                1,
                                keys.length));
            }
            var decoded = new ArrayList<Operation>();
            ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add);
            var writes = decoded.stream().filter(IndexOperationTrace::isMutation).toList();
            assertEquals(
                    aborted ? List.of() : List.of(102L, 103L, 104L),
                    writes.stream().map(Operation::rowId).toList());
            assertEquals(
                    aborted ? List.of() : List.of(3L, 4L, 5L),
                    writes.stream().map(Operation::mutationOrdinal).toList());
            assertEquals(
                    aborted
                            ? List.of()
                            : List.of(IndexKey.ofInt(1), IndexKey.ofInt(3), IndexKey.ofInt(2)),
                    writes.stream().map(Operation::key).toList());
            var filtered = (Map<?, ?>) writer.statistics().get("source_projection");
            assertEquals(aborted ? 5L : 0L, filtered.get("excluded_aborted_writes"));
            assertEquals(aborted ? 0L : 2L, filtered.get("coalesced_writes"));
            assertEquals(outcome == 2 ? 0L : 5L, filtered.get("peak_buffered_operations"));
        }
    }

    @Test
    public void sourceSnapshotValidationPrecedesScopeAndOutcomeFiltering() throws Exception {
        var file = temporary.getRoot().toPath().resolve("future-snapshot.pb.zst");
        try (var writer = new ProtoTrace.Writer(file, false)) {
            assertThrows(
                    IOException.class,
                    () ->
                            writer.accept(
                                    IndexOperationTrace.search(
                                            1,
                                            1,
                                            1,
                                            IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                            1,
                                            0,
                                            IndexOperationTrace.SNAPSHOT_SEARCH)));
        }
        var aborted =
                new ProtoTrace.Writer(file.resolveSibling("invalid-aborted-snapshot.pb.zst"), true);
        aborted.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        assertThrows(
                IOException.class,
                () ->
                        aborted.accept(
                                IndexOperationTrace.search(
                                                1,
                                                1,
                                                0,
                                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                                1,
                                                0,
                                                IndexOperationTrace.SNAPSHOT_SEARCH)
                                        .withTransaction(1, 0)));
        assertThrows(IOException.class, aborted::close);
    }

    @Test
    public void abortedSourceRetainsItsSnapshotAndWholeReadGroup() throws Exception {
        var file = temporary.getRoot().toPath().resolve("aborted-snapshots.pb.zst");
        var budget = new RecordingBudget();
        var writer = new ProtoTrace.Writer(file, true, budget);
        try (writer) {
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
            writer.accept(
                    IndexOperationTrace.search(
                                    1,
                                    1,
                                    0,
                                    IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                    0,
                                    1,
                                    IndexOperationTrace.SNAPSHOT_SEARCH)
                            .withTransaction(1, 0)
                            .withWorkUnitId(1));
            for (int member = 0; member < 2; member++)
                writer.accept(
                        IndexOperationTrace.search(
                                        13,
                                        1,
                                        0,
                                        IndexOperationTrace.Range.equal(IndexKey.ofInt(member + 1)),
                                        null,
                                        0,
                                        1,
                                        IndexOperationTrace.UNION_GROUP
                                                | IndexOperationTrace.SNAPSHOT_SEARCH,
                                        member,
                                        2)
                                .withTransaction(1, 0)
                                .withWorkUnitId(1));
            writer.accept(
                    IndexOperationTrace.write(
                                    14,
                                    IndexOperationTrace.UPSERT,
                                    1,
                                    0,
                                    IndexKey.ofInt(1),
                                    1,
                                    0,
                                    0,
                                    2)
                            .withTransaction(1, 1)
                            .withWorkUnitId(1)
                            .withExpansion(0, 1));
            assertEquals(0, budget.total());
            writer.accept(
                    IndexOperationTrace.transaction(
                            0, IndexOperationTrace.TRANSACTION_ABORT, 1, 1, 1));
        }
        var decoded = new ArrayList<Operation>();
        assertEquals(
                3, ProtoTrace.read(file, writer.sha256(), writer.logicalSha256(), decoded::add));
        assertEquals(3, budget.total());
        assertTrue(decoded.stream().allMatch(o -> o.transactionId() == 0));
        assertTrue(decoded.get(1).grouped());
        assertTrue(decoded.get(2).grouped());
        assertEquals(
                3L,
                ((Map<?, ?>) writer.statistics().get("source_projection"))
                        .get("retained_rollback_search_members"));
    }

    @Test
    public void malformedAbortedSourceIsRejectedBeforeItsWritesCanBeFiltered() throws Exception {
        var file = temporary.getRoot().toPath().resolve("malformed-source.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        writer.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        writer.accept(write(IndexOperationTrace.UPSERT, 2, 1, 1).withExpansion(0, 2));
        assertThrows(
                IOException.class,
                () ->
                        writer.accept(
                                IndexOperationTrace.transaction(
                                        0, IndexOperationTrace.TRANSACTION_ABORT, 1, 1, 1)));
        assertThrows(IOException.class, writer::close);
    }

    @Test
    public void corruptTruncatedAndMisboundFilesAreRejected() throws Exception {
        Path file = temporary.getRoot().toPath().resolve("trace.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            writer.accept(write(IndexOperationTrace.INSERT, 1, 0, 0));
        }
        byte[] complete = Files.readAllBytes(file);
        for (int magic : new int[] {0, 0x53494f5a}) {
            byte[] invalid = complete.clone();
            java.nio.ByteBuffer.wrap(invalid).putInt(magic);
            Files.write(file, invalid);
            assertThrows(
                    IOException.class,
                    () -> ProtoTrace.read(file, null, null, operation -> fail()));
        }
        for (int length : List.of(0, 3, complete.length - 1, complete.length - 16)) {
            Files.write(file, Arrays.copyOf(complete, length));
            assertThrows(
                    IOException.class, () -> ProtoTrace.read(file, null, null, operation -> {}));
        }
        Files.write(file, complete);
        assertThrows(
                IOException.class,
                () -> ProtoTrace.read(file, "wrong", writer.logicalSha256(), operation -> {}));
        assertThrows(
                IOException.class,
                () -> ProtoTrace.read(file, writer.sha256(), "wrong", operation -> {}));
        byte[] corrupt = complete.clone();
        corrupt[16] ^= 1;
        Files.write(file, corrupt);
        assertThrows(IOException.class, () -> ProtoTrace.read(file, null, null, operation -> {}));
        Files.write(file, Arrays.copyOf(complete, complete.length + 1));
        assertThrows(IOException.class, () -> ProtoTrace.read(file, null, null, operation -> {}));
    }

    @Test
    public void decodedDataAndTransactionMetadataAreValidatedBeforeTheyReachTheConsumer()
            throws Exception {
        var metadata = TraceMetadata.newBuilder().setSourceEvent(12).setWorkUnitId(1).build();
        var write =
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .setPut(
                                PutRequest.newBuilder()
                                        .setKey(ByteString.copyFrom(new byte[8]))
                                        .setValue(IndexEntry.rowId(1)))
                        .build();
        var badSearch =
                TraceRecord.newBuilder()
                        .setOperation(
                                TraceOperation.newBuilder()
                                        .setMetadata(metadata)
                                        .setScan(ScanRequest.newBuilder()))
                        .build();
        var group =
                TraceRecord.newBuilder()
                        .setOperation(
                                TraceOperation.newBuilder()
                                        .setMetadata(metadata)
                                        .setReadGroup(
                                                ReadGroup.newBuilder()
                                                        .addRequests(ReadRequest.newBuilder())
                                                        .addRequests(ReadRequest.newBuilder())))
                        .build();
        var transaction = transaction(1, 1);
        var empty = transaction(1, 0);
        var misplacedMetadata =
                com.google.protobuf.UnknownFieldSet.newBuilder()
                        .addField(
                                8,
                                com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                        .addLengthDelimited(metadata.toByteString())
                                        .build())
                        .build();
        var cases =
                List.of(
                        List.of(TraceRecord.newBuilder().setOperation(write).build()),
                        List.of(badSearch),
                        List.of(group),
                        List.of(
                                TraceRecord.newBuilder()
                                        .setOperation(
                                                write.toBuilder()
                                                        .setPut(
                                                                write.getPut().toBuilder()
                                                                        .setKey(
                                                                                ByteString.copyFrom(
                                                                                        HexFormat
                                                                                                .of()
                                                                                                .parseHex(
                                                                                                        "00000001000000000178")))))
                                        .build()),
                        List.of(transaction(0, 0)),
                        List.of(transaction(-1, 0)),
                        List.of(transaction(1, -1)),
                        List.of(transaction(1, ProtoTrace.MAX_TRANSACTION_OPERATIONS + 1L)),
                        List.of(transaction),
                        List.of(transaction, transaction),
                        List.of(empty, empty),
                        List.of(
                                transaction.toBuilder()
                                        .setUnknownFields(misplacedMetadata)
                                        .build()),
                        List.of(
                                transaction,
                                empty.toBuilder().setUnknownFields(misplacedMetadata).build()));
        for (var records : cases) {
            Path file = temporary.newFile().toPath();
            unchecked(file, records);
            var seen = new ArrayList<Operation>();
            assertThrows(IOException.class, () -> ProtoTrace.read(file, null, null, seen::add));
            var expectedControls =
                    records.equals(List.of(empty, empty))
                            ? List.of(
                                    IndexOperationTrace.TRANSACTION_BEGIN,
                                    IndexOperationTrace.TRANSACTION_COMMIT)
                            : records.get(0).equals(transaction)
                                    ? List.of(IndexOperationTrace.TRANSACTION_BEGIN)
                                    : List.<Integer>of();
            assertEquals(expectedControls, seen.stream().map(Operation::kind).toList());
            assertTrue(seen.stream().allMatch(o -> o.sourceEvent() == 0));
        }
    }

    /** Read groups and private writes are checked against the encoded requests they arrive in. */
    @Test
    public void readGroupsAndPrivateWritesMustStayWithinTheirEncodedRequest() throws Exception {
        var metadata =
                TraceMetadata.newBuilder()
                        .setSourceEvent(1)
                        .setWorkUnitId(1)
                        .setExpectedCount(1)
                        .build();
        java.util.function.BiFunction<Integer, Long, ReadRequest> primaryGet =
                (table, ts) ->
                        ReadRequest.newBuilder()
                                .setGet(
                                        GetRequest.newBuilder()
                                                .setKey(
                                                        new IndexEntry(
                                                                        table,
                                                                        0,
                                                                        null,
                                                                        IndexKey.ofInt(ts))
                                                                .bytes())
                                                .setReadTs(ts))
                                .build();
        java.util.function.Function<ByteString, Mutation> put =
                key ->
                        Mutation.newBuilder()
                                .setPut(
                                        PutRequest.newBuilder()
                                                .setKey(key)
                                                .setValue(IndexEntry.rowId(3)))
                                .build();
        var pinned = new IndexEntry(1, 1, IndexKey.ofInt(10), IndexKey.ofInt(3)).bytes();
        var scan =
                ScanRequest.newBuilder()
                        .setReadTs(5)
                        .setStartKey(IndexEntry.bound(1, 1, IndexKey.ofInt(10), false))
                        .setEndKey(IndexEntry.bound(1, 1, IndexKey.ofInt(20), true))
                        .build();
        var inside = new IndexEntry(1, 1, IndexKey.ofInt(20), IndexKey.ofInt(3)).bytes();
        var valid = new LinkedHashMap<String, TraceOperation>();
        valid.put(
                "group",
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .setReadGroup(
                                ReadGroup.newBuilder()
                                        .setCombineMode(ReadGroup.CombineMode.UNION)
                                        .addRequests(primaryGet.apply(1, 5L))
                                        .addRequests(primaryGet.apply(1, 5L)))
                        .build());
        valid.put(
                "pinned private write",
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .addLocalLocators(ByteString.EMPTY)
                        .setGet(
                                GetRequest.newBuilder()
                                        .setKey(pinned)
                                        .setReadTs(5)
                                        .addLocalWrites(put.apply(pinned)))
                        .build());
        valid.put(
                "scan private write",
                TraceOperation.newBuilder()
                        .setMetadata(metadata)
                        .addLocalLocators(ByteString.EMPTY)
                        .setScan(scan.toBuilder().addLocalWrites(put.apply(inside)))
                        .build());
        var invalid = new LinkedHashMap<String, TraceOperation>();
        invalid.put(
                "single-member group",
                valid.get("group").toBuilder()
                        .setReadGroup(
                                valid.get("group").getReadGroup().toBuilder().removeRequests(1))
                        .build());
        invalid.put(
                "group across read points",
                valid.get("group").toBuilder()
                        .setReadGroup(
                                valid.get("group").getReadGroup().toBuilder()
                                        .setRequests(1, primaryGet.apply(1, 6L)))
                        .build());
        invalid.put(
                "group across tables",
                valid.get("group").toBuilder()
                        .setReadGroup(
                                valid.get("group").getReadGroup().toBuilder()
                                        .setRequests(1, primaryGet.apply(2, 5L)))
                        .build());
        // Same table, index and indexed value as the pinned entry, but another primary key.
        invalid.put(
                "pinned write of another row",
                valid.get("pinned private write").toBuilder()
                        .setGet(
                                valid.get("pinned private write").getGet().toBuilder()
                                        .setLocalWrites(
                                                0,
                                                put.apply(
                                                        new IndexEntry(
                                                                        1,
                                                                        1,
                                                                        IndexKey.ofInt(10),
                                                                        IndexKey.ofInt(4))
                                                                .bytes())))
                        .build());
        invalid.put(
                "scan write outside range",
                valid.get("scan private write").toBuilder()
                        .setScan(
                                scan.toBuilder()
                                        .addLocalWrites(
                                                put.apply(
                                                        new IndexEntry(
                                                                        1,
                                                                        1,
                                                                        IndexKey.ofInt(21),
                                                                        IndexKey.ofInt(3))
                                                                .bytes())))
                        .build());
        invalid.put(
                "scan write of another index",
                valid.get("scan private write").toBuilder()
                        .setScan(
                                scan.toBuilder()
                                        .addLocalWrites(
                                                put.apply(
                                                        new IndexEntry(
                                                                        1,
                                                                        0,
                                                                        null,
                                                                        IndexKey.ofInt(15))
                                                                .bytes())))
                        .build());
        invalid.put(
                "negative private locator",
                valid.get("scan private write").toBuilder()
                        .setLocalLocators(0, IndexEntry.locator(-1, 0))
                        .build());
        invalid.put(
                "missing private locator",
                valid.get("pinned private write").toBuilder().clearLocalLocators().build());
        invalid.put(
                "extra private locator",
                valid.get("pinned private write").toBuilder()
                        .addLocalLocators(ByteString.EMPTY)
                        .build());
        invalid.put(
                "malformed private locator",
                valid.get("scan private write").toBuilder()
                        .setLocalLocators(0, ByteString.copyFrom(new byte[8]))
                        .build());
        for (var cases : List.of(valid, invalid))
            for (var entry : cases.entrySet()) {
                Path file =
                        temporary
                                .getRoot()
                                .toPath()
                                .resolve(entry.getKey().replace(' ', '-') + ".pb.zst");
                unchecked(
                        file,
                        List.of(TraceRecord.newBuilder().setOperation(entry.getValue()).build()));
                if (cases == valid)
                    assertTrue(
                            entry.getKey(), ProtoTrace.read(file, null, null, ignored -> {}) > 0);
                else
                    assertThrows(
                            entry.getKey(),
                            IOException.class,
                            () -> ProtoTrace.read(file, null, null, ignored -> {}));
            }
    }

    @Test
    public void transactionMetadataRejectsUnsupportedFieldsAndSplitReadGroups() throws Exception {
        var unknown =
                com.google.protobuf.UnknownFieldSet.newBuilder()
                        .addField(
                                99,
                                com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                        .addVarint(1)
                                        .build())
                        .build();
        var transaction = transaction(1, 1);
        for (var records :
                List.of(
                        List.of(transaction.toBuilder().setUnknownFields(unknown).build()),
                        List.of(
                                transaction.toBuilder()
                                        .setTransaction(
                                                transaction.getTransaction().toBuilder()
                                                        .setUnknownFields(unknown))
                                        .build()))) {
            Path file = temporary.newFile().toPath();
            unchecked(file, records);
            assertThrows(IOException.class, () -> ProtoTrace.read(file, null, null, ignored -> {}));
        }
        // A two-member read group cannot fit a one-request transaction, even though it is one
        // record.
        Path file = temporary.newFile().toPath();
        var get =
                ReadRequest.newBuilder()
                        .setGet(
                                GetRequest.newBuilder()
                                        .setKey(
                                                new IndexEntry(1, 0, null, IndexKey.ofInt(1))
                                                        .bytes()))
                        .build();
        var group =
                TraceRecord.newBuilder()
                        .setOperation(
                                TraceOperation.newBuilder()
                                        .setMetadata(
                                                TraceMetadata.newBuilder()
                                                        .setSourceEvent(1)
                                                        .setWorkUnitId(1))
                                        .setReadGroup(
                                                ReadGroup.newBuilder()
                                                        .setCombineMode(ReadGroup.CombineMode.UNION)
                                                        .addRequests(get)
                                                        .addRequests(get)))
                        .build();
        unchecked(file, List.of(transaction, group));
        assertThrows(IOException.class, () -> ProtoTrace.read(file, null, null, ignored -> {}));
        unchecked(file, List.of(transaction(1, 2), group));
        assertEquals(2, ProtoTrace.read(file, null, null, ignored -> {}));
    }

    private static TraceRecord transaction(long version, long requests) {
        return TraceRecord.newBuilder()
                .setTransaction(
                        TraceTransaction.newBuilder()
                                .setCommitVersion(version)
                                .setRequestCount(requests))
                .build();
    }

    /** Frame deliberately invalid messages independently of the production writer's checks. */
    private static void unchecked(Path file, List<TraceRecord> records) throws IOException {
        var bytes = new java.io.ByteArrayOutputStream();
        for (var record : records) record.writeDelimitedTo(bytes);
        framed(file, bytes.toByteArray(), records.size());
    }

    @Test
    public void messageLengthsAndRecordCountCannotEscapeTheirBlock() throws Exception {
        Path file = temporary.newFile().toPath();
        for (byte[] plain :
                List.of(
                        new byte[0],
                        new byte[] {0},
                        new byte[] {10, 8, 1},
                        new byte[] {(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff, 15})) {
            framed(file, plain, 1);
            assertThrows(
                    IOException.class, () -> ProtoTrace.read(file, null, null, operation -> {}));
        }
    }

    private static void framed(Path file, byte[] plain, int records) throws IOException {
        byte[] compressed = com.github.luben.zstd.Zstd.compress(plain);
        var crc = new java.util.zip.CRC32C();
        crc.update(plain);
        try (var output = new java.io.DataOutputStream(Files.newOutputStream(file))) {
            output.writeInt(0x53495042);
            output.writeInt(records);
            output.writeInt(compressed.length);
            output.writeInt(plain.length);
            output.writeInt((int) crc.getValue());
            output.write(compressed);
            for (int i = 0; i < 4; i++) output.writeInt(0);
        }
    }

    @Test
    public void inventoryBindsTheCanonicalFileCountAndIdentity() throws Exception {
        Path root = temporary.getRoot().toPath();
        var writer = new ProtoTrace.Writer(root.resolve("baseline.pb.zst"), true);
        try (writer) {
            writer.accept(write(IndexOperationTrace.INSERT, 1, 0, 0));
        }
        var file = new com.google.gson.Gson().toJsonTree(ProtoTrace.file(writer)).getAsJsonObject();
        var manifest = new com.google.gson.JsonObject();
        var inventory = new com.google.gson.JsonObject();
        inventory.add("baseline", file);
        manifest.add("proto_files", inventory);
        manifest.addProperty(
                "baseline_trace_sha256", ProtoTrace.identity(writer.logicalSha256(), 1));
        assertEquals(1, ProtoTrace.source(root, manifest, "baseline").read(operation -> {}));
        file.addProperty("operations", 2);
        assertThrows(IOException.class, () -> ProtoTrace.source(root, manifest, "baseline"));
        manifest.addProperty(
                "baseline_trace_sha256", ProtoTrace.identity(writer.logicalSha256(), 2));
        assertThrows(
                IOException.class,
                () -> ProtoTrace.source(root, manifest, "baseline").read(operation -> {}));
        file.addProperty("operations", 1);
        manifest.addProperty(
                "baseline_trace_sha256", ProtoTrace.identity(writer.logicalSha256(), 1));
        Files.move(root.resolve("baseline.pb.zst"), root.resolve("moved.pb.zst"));
        assertThrows(
                IOException.class,
                () -> ProtoTrace.source(root, manifest, "baseline").read(operation -> {}));
        inventory.add("baseline", new com.google.gson.JsonArray());
        assertThrows(IOException.class, () -> ProtoTrace.source(root, manifest, "baseline"));
    }

    @Test
    public void unfinishedTransactionsAndGroupsCannotBePublished() throws Exception {
        Path root = temporary.getRoot().toPath();
        var transaction = new ProtoTrace.Writer(root.resolve("transaction.pb.zst"), true);
        transaction.accept(
                IndexOperationTrace.transaction(0, IndexOperationTrace.TRANSACTION_BEGIN, 1, 1, 0));
        assertThrows(IOException.class, transaction::close);
        var group = new ProtoTrace.Writer(root.resolve("group.pb.zst"), true);
        group.accept(
                IndexOperationTrace.search(
                                1,
                                1,
                                0,
                                IndexOperationTrace.Range.equal(IndexKey.ofInt(1)),
                                null,
                                0,
                                0,
                                IndexOperationTrace.UNION_GROUP,
                                0,
                                2)
                        .withWorkUnitId(1));
        assertThrows(IOException.class, group::close);
    }

    @Test
    public void multipleBlocksPreserveEveryMemberAndRequireTheirFinalTerminator() throws Exception {
        Path file = temporary.getRoot().toPath().resolve("blocks.pb.zst");
        var writer = new ProtoTrace.Writer(file, true);
        try (writer) {
            for (int i = 1; i <= 9000; i++)
                writer.accept(
                        IndexOperationTrace.write(
                                        0,
                                        IndexOperationTrace.INSERT,
                                        1,
                                        0,
                                        IndexKey.ofInt(i),
                                        0,
                                        0,
                                        0,
                                        i)
                                .withWorkUnitId(1));
        }
        long[] expected = {1};
        assertEquals(
                9000,
                ProtoTrace.read(
                        file,
                        writer.sha256(),
                        writer.logicalSha256(),
                        operation -> {
                            assertEquals(IndexKey.ofInt(expected[0]), operation.key());
                            assertEquals(expected[0]++, operation.rowId());
                        }));
        assertEquals(9001, expected[0]);
    }
}
