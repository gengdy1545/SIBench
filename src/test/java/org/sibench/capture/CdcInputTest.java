package org.sibench.capture;

import static org.junit.Assert.*;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.protobuf.ByteString;
import io.pixelsdb.pixels.sink.SinkProto;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CdcInputTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void emptyTransactionsAreValidatedRetainedAndExcludedFromSourceEvents()
            throws Exception {
        Path root = transactions(2, 0, 1, 0, 0, 1, 0, 2, 0);
        var counts = new CdcInput.Counts(8, 3, 2, 1);
        assertEquals(counts, CdcInput.check(root, 2L).get("counts"));
        var ends = new java.util.ArrayList<String>();
        assertEquals(
                counts,
                CdcInput.stream(
                        root,
                        read(root),
                        0,
                        () -> true,
                        (table, bytes) -> {
                            if (table == -1) {
                                var metadata = SinkProto.TransactionMetadata.parseFrom(bytes);
                                if (metadata.getStatus() == SinkProto.TransactionStatus.END)
                                    ends.add(metadata.getId());
                            }
                        }));
        assertEquals(java.util.List.of("1", "2", "3", "4", "5", "6", "7", "8"), ends);
        assertEquals(
                new CdcInput.Counts(1, 0, 0, 0),
                CdcInput.stream(root, read(root), 1, () -> true, (table, bytes) -> {}));
        assertThrows(IOException.class, () -> CdcInput.check(root, 1L));
        assertThrows(IOException.class, () -> CdcInput.check(root, 0L));
        var out = new java.io.ByteArrayOutputStream();
        var err = new java.io.ByteArrayOutputStream();
        assertEquals(
                err.toString(),
                0,
                org.sibench.cli.Sibench.run(
                        new String[] {"check-cdc-input", root.toString(), "2"},
                        new java.io.PrintStream(out),
                        new java.io.PrintStream(err)));
        assertNotEquals(
                0,
                org.sibench.cli.Sibench.run(
                        new String[] {"check-cdc-input", root.toString(), "3"},
                        new java.io.PrintStream(out),
                        new java.io.PrintStream(err)));
    }

    @Test
    public void emptyTransactionsCannotReplaceMissingBusinessEventsOrMarkers() throws Exception {
        // Total transactions alone cannot distinguish an empty transaction from a missing business
        // event.
        for (int[] kinds : new int[][] {{1, 0, 2}, {1, 1, 1, 2}, {1, 1, 0}, {1, 1, 2, 2}}) {
            Path root = transactions(2, kinds);
            assertThrows(IOException.class, () -> CdcInput.check(root, null));
            var bound = CdcInput.bind(root);
            assertThrows(
                    IOException.class,
                    () ->
                            CdcInput.stream(
                                    bound.directory(),
                                    bound.manifest(),
                                    0,
                                    () -> true,
                                    (table, bytes) -> {}));
        }
    }

    @Test
    public void markerMustNotMixWithBusinessRowsOrContainMultipleRows() throws Exception {
        for (int kind : new int[] {3, 4}) {
            Path root = transactions(1, 1, kind);
            var failure = assertThrows(IOException.class, () -> CdcInput.check(root, null));
            assertTrue(failure.getMessage(), failure.getMessage().contains("standalone"));
            var bound = CdcInput.bind(root);
            assertThrows(
                    IOException.class,
                    () ->
                            CdcInput.stream(
                                    bound.directory(),
                                    bound.manifest(),
                                    0,
                                    () -> true,
                                    (table, bytes) -> {}));
        }
    }

    @Test
    public void commonCountersAreRequiredAndMustMatchFrames() throws Exception {
        Path root = transactions(1, 1, 0, 2);
        var original = read(root);
        assertEquals(
                java.util.Set.of("transactions", "changes", "businessChanges", "markers"),
                original.getAsJsonObject("counts").keySet());
        for (String field : original.getAsJsonObject("counts").keySet()) {
            var missing = original.deepCopy();
            missing.getAsJsonObject("counts").remove(field);
            write(root, missing);
            assertThrows(field, IOException.class, () -> CdcInput.check(root, null));
            var wrong = original.deepCopy();
            wrong.getAsJsonObject("counts")
                    .addProperty(
                            field, original.getAsJsonObject("counts").get(field).getAsLong() + 1);
            write(root, wrong);
            assertThrows(field, IOException.class, () -> CdcInput.check(root, null));
        }
        var extra = original.deepCopy();
        extra.getAsJsonObject("counts").addProperty("unknown", 0);
        write(root, extra);
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
        // Internally consistent declared totals still have to agree with the consumed frames.
        var wrongTotals = original.deepCopy();
        wrongTotals.getAsJsonObject("counts").addProperty("changes", 3);
        wrongTotals.getAsJsonObject("counts").addProperty("businessChanges", 2);
        write(root, wrongTotals);
        var bound = CdcInput.bind(root);
        assertThrows(
                IOException.class,
                () ->
                        CdcInput.stream(
                                bound.directory(),
                                bound.manifest(),
                                0,
                                () -> true,
                                (table, bytes) -> {}));
    }

    @Test
    public void hybenchUsesCommonCountersAndRetainsEmptyTransactionsInPrefixes() throws Exception {
        Path root = transactions(1, 0, 1, 2, 0, 1, 2);
        var document = read(root);
        document.add("source_evidence", new Gson().toJsonTree(Map.of("benchmark", "hybench")));
        write(root, document);
        assertEquals(new CdcInput.Counts(6, 4, 2, 2), CdcInput.check(root, null).get("counts"));
        var ends = new java.util.ArrayList<String>();
        assertEquals(
                new CdcInput.Counts(2, 1, 1, 0),
                CdcInput.stream(
                        root,
                        document,
                        2,
                        () -> true,
                        (table, bytes) -> {
                            if (table == -1) {
                                var metadata = SinkProto.TransactionMetadata.parseFrom(bytes);
                                if (metadata.getStatus() == SinkProto.TransactionStatus.END)
                                    ends.add(metadata.getId());
                            }
                        }));
        assertEquals(java.util.List.of("1", "2"), ends);
    }

    @Test
    public void completedSourceEventsAreRequiredOnlyForSysbench() throws Exception {
        Path root = transactions(1, 1, 0, 2);
        var document = read(root);
        document.getAsJsonObject("source_evidence").remove("completed_source_events");
        write(root, document);
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
        document.getAsJsonObject("source_evidence").addProperty("benchmark", "hybench");
        write(root, document);
        assertEquals("passed", CdcInput.check(root, null).get("status"));
        assertThrows(IOException.class, () -> CdcInput.check(root, 1L));
        document.getAsJsonObject("source_evidence").addProperty("completed_source_events", 1);
        write(root, document);
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
    }

    @Test
    public void admissionStopsBeforeBeginAndStillHashesTheUnreadTail() throws Exception {
        Path root = fixture(1, 1), file = root.resolve("cdc/00000000.proto");
        byte[] original = Files.readAllBytes(file);
        int transactions = 2048;
        try (var output = Files.newOutputStream(file, java.nio.file.StandardOpenOption.APPEND)) {
            for (int i = 1; i < transactions; i++) output.write(original);
        }
        var document = read(root);
        var entry = InputFiles.file(root, file);
        entry.addProperty("transactions", transactions);
        var files = new JsonArray();
        files.add(entry);
        document.add("cdc_files", files);
        document.add(
                "counts",
                new Gson()
                        .toJsonTree(
                                new CdcInput.Counts(transactions, transactions, transactions, 0)));
        var frames = new java.util.ArrayList<Integer>();
        int[] admissions = {0};
        assertEquals(
                new CdcInput.Counts(1, 1, 1, 0),
                CdcInput.stream(
                        root,
                        document,
                        transactions,
                        () -> ++admissions[0] == 1,
                        (table, bytes) -> frames.add(table)));
        assertEquals(java.util.List.of(-1, 1, -1), frames);
        assertEquals(2, admissions[0]);
        // Corruption beyond the first read buffer must still fail after admission stops.
        byte[] changed = Files.readAllBytes(file);
        var tail = java.nio.ByteBuffer.wrap(changed);
        tail.position(original.length * (transactions - 1));
        boolean replaced = false;
        while (tail.hasRemaining()) {
            int table = tail.getInt(), size = tail.getInt(), offset = tail.position();
            byte[] bytes = new byte[size];
            tail.get(bytes);
            if (table == -1) continue;
            var row = SinkProto.RowRecord.parseFrom(bytes);
            byte[] replacement =
                    row.toBuilder()
                            .setAfter(
                                    row.getAfter().toBuilder()
                                            .setValues(
                                                    0,
                                                    row.getAfter().getValues(0).toBuilder()
                                                            .setValue(
                                                                    ByteString.copyFrom(
                                                                            new byte[] {
                                                                                0, 0, 0, 2
                                                                            }))))
                            .build()
                            .toByteArray();
            assertEquals(size, replacement.length);
            System.arraycopy(replacement, 0, changed, offset, size);
            replaced = true;
            break;
        }
        assertTrue(replaced);
        Files.write(file, changed);
        admissions[0] = 0;
        assertTrue(
                assertThrows(
                                IOException.class,
                                () ->
                                        CdcInput.stream(
                                                root,
                                                document,
                                                0,
                                                () -> ++admissions[0] == 1,
                                                (table, bytes) -> {}))
                        .getMessage()
                        .contains("digest differs"));
    }

    @Test
    public void rejectingFirstAdmissionSendsNoPartialTransaction() throws Exception {
        Path root = fixture(1, 1);
        assertEquals(
                new CdcInput.Counts(0, 0, 0, 0),
                CdcInput.stream(
                        root,
                        read(root),
                        0,
                        () -> false,
                        (table, bytes) -> fail("No frame should be forwarded")));
    }

    @Test
    public void prefixValidatesConsumedFilesWithoutReadingLaterPayloads() throws Exception {
        Path root = fixture(1, 1);
        Path later = root.resolve("cdc/00000001.proto");
        Files.copy(root.resolve("cdc/00000000.proto"), later);
        var document = read(root);
        var descriptor = InputFiles.file(root, later);
        descriptor.addProperty("transactions", 1);
        document.getAsJsonArray("cdc_files").add(descriptor);
        document.add("counts", new Gson().toJsonTree(new CdcInput.Counts(2, 2, 2, 0)));
        write(root, document);
        byte[] bytes = Files.readAllBytes(later);
        bytes[bytes.length - 1] ^= 1;
        Files.write(later, bytes);
        var bound = CdcInput.bind(root);
        assertEquals(
                new CdcInput.Counts(1, 1, 1, 0),
                CdcInput.stream(
                        bound.directory(), bound.manifest(), 1, () -> true, (table, frame) -> {}));
        assertThrows(
                IOException.class,
                () ->
                        CdcInput.stream(
                                bound.directory(),
                                bound.manifest(),
                                0,
                                () -> true,
                                (table, frame) -> {}));
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
    }

    @Test
    public void portableInputChecksWithoutAnEngineOrSourceCheckout() throws Exception {
        Path root = fixture(1, 1);
        Path relocated = root.resolveSibling("relocated");
        Files.move(root, relocated);
        assertEquals("passed", CdcInput.check(relocated, null).get("status"));
    }

    @Test
    public void delayedFileLengthHasABoundedBarrierAndNeverBypassesContentChecks()
            throws Exception {
        Path root = fixture(1, 1), file = root.resolve("cdc/00000000.proto");
        byte[] bytes = Files.readAllBytes(file);
        Files.writeString(
                root.resolve("cdc/files.json"),
                "[{\"name\":\"00000000.proto\",\"bytes\":" + bytes.length + "}]");
        Files.write(file, java.util.Arrays.copyOf(bytes, bytes.length - 1));
        assertThrows(
                IOException.class,
                () -> CdcInput.awaitClosedFileSizes(root, java.time.Duration.ofMillis(10)));
        var publisher = java.util.concurrent.Executors.newSingleThreadExecutor();
        try {
            var pending =
                    publisher.submit(
                            () -> {
                                Thread.sleep(50);
                                Files.write(file, bytes);
                                return null;
                            });
            CdcInput.awaitClosedFileSizes(root, java.time.Duration.ofSeconds(2));
            pending.get();
        } finally {
            publisher.shutdownNow();
        }
        assertEquals("passed", CdcInput.check(root, null).get("status"));
        bytes[bytes.length - 1] ^= 1;
        Files.write(file, bytes);
        CdcInput.awaitClosedFileSizes(root, java.time.Duration.ofMillis(10));
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
        Files.writeString(
                root.resolve("cdc/files.json"), "[{\"name\":\"../../outside\",\"bytes\":0}]");
        assertThrows(
                IOException.class,
                () -> CdcInput.awaitClosedFileSizes(root, java.time.Duration.ofSeconds(2)));
    }

    @Test
    public void replayRejectsOversizedPrefixesAndPropagatesSinkFailures() throws Exception {
        Path root = fixture(1, 1);
        assertThrows(
                IOException.class,
                () -> CdcInput.stream(root, read(root), 2, () -> true, (table, bytes) -> {}));
        var sinkFailure = new IOException("deliberate sink failure");
        assertSame(
                sinkFailure,
                assertThrows(
                        IOException.class,
                        () ->
                                CdcInput.stream(
                                        root,
                                        read(root),
                                        0,
                                        () -> true,
                                        (table, bytes) -> {
                                            throw sinkFailure;
                                        })));
    }

    @Test
    public void structurallyWrongFilesAreRejectedEvenWithMatchingHashes() throws Exception {
        for (int[] wrong : new int[][] {{2, 1}, {1, 2}, {1, 0}}) {
            Path root = fixture(wrong[0], wrong[1]);
            assertThrows(IOException.class, () -> CdcInput.check(root, null));
            var bound = CdcInput.bind(root);
            assertThrows(
                    IOException.class,
                    () ->
                            CdcInput.stream(
                                    bound.directory(),
                                    bound.manifest(),
                                    0,
                                    () -> true,
                                    (table, bytes) -> {}));
        }
    }

    @Test
    public void truncatedFramesAreRejectedWithMatchingFileDescriptors() throws Exception {
        Path root = fixture(1, 1), file = root.resolve("cdc/00000000.proto");
        byte[] data = Files.readAllBytes(file);
        Files.write(file, java.util.Arrays.copyOf(data, data.length - 1));
        var document = read(root);
        var item = InputFiles.file(root, file);
        item.addProperty("transactions", 1);
        var files = new JsonArray();
        files.add(item);
        document.add("cdc_files", files);
        write(root, document);
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
    }

    @Test
    public void experimentBindingChecksDescriptorsAndReplayChecksConsumedContents()
            throws Exception {
        Path root = fixture(1, 1);
        // A same-size CSV change is caught only by full input checks; experiments never read the
        // copy.
        Files.writeString(root.resolve("baseline/a.csv"), "2\n");
        assertThrows(IOException.class, () -> CdcInput.open(root));
        assertEquals(1, CdcInput.bind(root).counts().transactions());
        Files.writeString(root.resolve("baseline/a.csv"), "22\n");
        assertThrows(IOException.class, () -> CdcInput.bind(root));
        Path frames = fixture(1, 1), file = frames.resolve("cdc/00000000.proto");
        byte[] data = Files.readAllBytes(file);
        data[data.length - 1] ^= 1;
        Files.write(file, data);
        var bound = CdcInput.bind(frames);
        assertThrows(
                IOException.class,
                () ->
                        CdcInput.stream(
                                bound.directory(),
                                bound.manifest(),
                                0,
                                () -> true,
                                (table, bytes) -> {}));
    }

    @Test
    public void missingExtraAndUnorderedFilesAreRejected() throws Exception {
        Path missing = fixture(1, 1);
        Files.delete(missing.resolve("cdc/00000000.proto"));
        assertThrows(IOException.class, () -> CdcInput.check(missing, null));
        Path extra = fixture(1, 1);
        Files.copy(extra.resolve("cdc/00000000.proto"), extra.resolve("cdc/00000001.proto"));
        assertThrows(IOException.class, () -> CdcInput.check(extra, null));
        Path wrongOrder = fixture(1, 1);
        Files.move(
                wrongOrder.resolve("cdc/00000000.proto"), wrongOrder.resolve("cdc/00000001.proto"));
        var doc = read(wrongOrder);
        doc.getAsJsonArray("cdc_files")
                .get(0)
                .getAsJsonObject()
                .addProperty("path", "cdc/00000001.proto");
        write(wrongOrder, doc);
        assertThrows(IOException.class, () -> CdcInput.check(wrongOrder, null));
    }

    @Test
    public void pathEscapeAndWrongBaselineCountAreRejected() throws Exception {
        Path root = fixture(1, 1);
        var doc = read(root);
        doc.getAsJsonObject("baseline_rows").addProperty("a", 2);
        write(root, doc);
        assertThrows(IOException.class, () -> CdcInput.check(root, null));
        Path linked = fixture(1, 1);
        Files.delete(linked.resolve("baseline/a.csv"));
        Files.createSymbolicLink(linked.resolve("baseline/a.csv"), root.resolve("baseline/a.csv"));
        assertThrows(IOException.class, () -> CdcInput.check(linked, null));
        Path aliased = fixture(1, 1);
        doc = read(aliased);
        doc.getAsJsonObject("baseline_files")
                .getAsJsonObject("a.csv")
                .addProperty("path", "baseline//a.csv");
        write(aliased, doc);
        assertThrows(IOException.class, () -> CdcInput.check(aliased, null));
        Path fractional = fixture(1, 1);
        doc = read(fractional);
        doc.getAsJsonArray("cdc_files").get(0).getAsJsonObject().addProperty("transactions", 1.5);
        write(fractional, doc);
        assertThrows(IOException.class, () -> CdcInput.check(fractional, null));
    }

    /** Handwritten frames: 0 empty, 1 business, 2 marker, 3 mixed, 4 repeated marker rows. */
    private Path transactions(long expectedEvents, int... kinds) throws Exception {
        Path root = fixture(1, 1), file = root.resolve("cdc/00000000.proto");
        long changes = 0, business = 0, markers = 0;
        try (var output = new DataOutputStream(Files.newOutputStream(file))) {
            for (int i = 0; i < kinds.length; i++) {
                String id = Integer.toString(i + 1);
                int kind = kinds[i];
                String[] tables =
                        switch (kind) {
                            case 0 -> new String[0];
                            case 1 -> new String[] {"a"};
                            case 2 -> new String[] {"sibench_marker"};
                            case 3 -> new String[] {"a", "sibench_marker"};
                            case 4 -> new String[] {"sibench_marker", "sibench_marker"};
                            default -> throw new AssertionError(kind);
                        };
                frame(
                        output,
                        -1,
                        SinkProto.TransactionMetadata.newBuilder()
                                .setId(id)
                                .setStatus(SinkProto.TransactionStatus.BEGIN)
                                .build());
                var tableCounts = new java.util.LinkedHashMap<String, Long>();
                for (int n = 0; n < tables.length; n++) {
                    String table = tables[n];
                    long order = tableCounts.merge(table, 1L, Long::sum);
                    boolean marker = table.equals("sibench_marker");
                    changes++;
                    if (marker) markers++;
                    else business++;
                    frame(
                            output,
                            marker ? 2 : 1,
                            SinkProto.RowRecord.newBuilder()
                                    .setOp(SinkProto.OperationType.INSERT)
                                    .setSource(
                                            SinkProto.SourceInfo.newBuilder()
                                                    .setDb("postgres")
                                                    .setSchema("public")
                                                    .setTable(table))
                                    .setTransaction(
                                            SinkProto.TransactionInfo.newBuilder()
                                                    .setId(id)
                                                    .setTotalOrder(n + 1)
                                                    .setDataCollectionOrder(order))
                                    .setAfter(
                                            SinkProto.RowValue.newBuilder()
                                                    .addValues(
                                                            SinkProto.ColumnValue.newBuilder()
                                                                    .setValue(
                                                                            ByteString.copyFrom(
                                                                                    new byte
                                                                                            [marker
                                                                                                    ? 8
                                                                                                    : 4]))))
                                    .build());
                }
                var end =
                        SinkProto.TransactionMetadata.newBuilder()
                                .setId(id)
                                .setStatus(SinkProto.TransactionStatus.END)
                                .setEventCount(tables.length);
                tableCounts.forEach(
                        (table, count) ->
                                end.addDataCollections(
                                        SinkProto.DataCollection.newBuilder()
                                                .setDataCollection("public." + table)
                                                .setEventCount(count)));
                frame(output, -1, end.build());
            }
        }
        var document = read(root);
        var files = new JsonArray();
        var entry = InputFiles.file(root, file);
        entry.addProperty("transactions", kinds.length);
        files.add(entry);
        document.add("cdc_files", files);
        document.add(
                "counts",
                new Gson()
                        .toJsonTree(new CdcInput.Counts(kinds.length, changes, business, markers)));
        document.add(
                "source_evidence",
                new Gson()
                        .toJsonTree(
                                Map.of(
                                        "benchmark",
                                        "sysbench",
                                        "completed_source_events",
                                        expectedEvents)));
        write(root, document);
        return root;
    }

    private Path fixture(int rowOrder, long endCount) throws Exception {
        Path root = temporary.newFolder().toPath();
        Files.createDirectory(root.resolve("baseline"));
        Files.createDirectory(root.resolve("cdc"));
        Path csv = Files.writeString(root.resolve("baseline/a.csv"), "1\n");
        Path schema =
                Files.writeString(
                        root.resolve("schema.tsv"),
                        "a\tid\tid:int\nsibench_marker\tid\tid:bigint\n");
        Path ddl =
                Files.writeString(
                        root.resolve("schema.sql"), "CREATE TABLE a(id int PRIMARY KEY);\n");
        Path file = root.resolve("cdc/00000000.proto");
        try (var stream = new DataOutputStream(Files.newOutputStream(file))) {
            frame(
                    stream,
                    -1,
                    SinkProto.TransactionMetadata.newBuilder()
                            .setId("71")
                            .setStatus(SinkProto.TransactionStatus.BEGIN)
                            .build());
            frame(
                    stream,
                    1,
                    SinkProto.RowRecord.newBuilder()
                            .setOp(SinkProto.OperationType.INSERT)
                            .setSource(
                                    SinkProto.SourceInfo.newBuilder()
                                            .setDb("postgres")
                                            .setSchema("public")
                                            .setTable("a"))
                            .setTransaction(
                                    SinkProto.TransactionInfo.newBuilder()
                                            .setId("71")
                                            .setTotalOrder(rowOrder)
                                            .setDataCollectionOrder(1))
                            .setAfter(
                                    SinkProto.RowValue.newBuilder()
                                            .addValues(
                                                    SinkProto.ColumnValue.newBuilder()
                                                            .setValue(
                                                                    ByteString.copyFrom(
                                                                            new byte[] {
                                                                                0, 0, 0, 1
                                                                            }))))
                            .build());
            frame(
                    stream,
                    -1,
                    SinkProto.TransactionMetadata.newBuilder()
                            .setId("71")
                            .setStatus(SinkProto.TransactionStatus.END)
                            .setEventCount(endCount)
                            .addDataCollections(
                                    SinkProto.DataCollection.newBuilder()
                                            .setDataCollection("public.a")
                                            .setEventCount(endCount))
                            .build());
        }
        var document = new JsonObject();
        document.addProperty("kind", "pixels_cdc_input");
        document.addProperty("status", "complete");
        document.add("schema", InputFiles.file(root, schema));
        document.add("source_ddl", InputFiles.file(root, ddl));
        document.add("baseline_rows", new Gson().toJsonTree(Map.of("a", 1)));
        var baselines = new JsonObject();
        var entry = InputFiles.file(root, csv);
        entry.addProperty("table", "a");
        entry.addProperty("rows", 1);
        baselines.add("a.csv", entry);
        document.add("baseline_files", baselines);
        var files = new JsonArray();
        var value = InputFiles.file(root, file);
        value.addProperty("transactions", 1);
        files.add(value);
        document.add("cdc_files", files);
        document.add("counts", new Gson().toJsonTree(new CdcInput.Counts(1, 1, 1, 0)));
        write(root, document);
        return root;
    }

    private static void frame(
            DataOutputStream output, int key, com.google.protobuf.MessageLite message)
            throws IOException {
        output.writeInt(key);
        output.writeInt(message.getSerializedSize());
        output.write(message.toByteArray());
    }

    private static JsonObject read(Path root) throws IOException {
        return com.google.gson.JsonParser.parseString(
                        Files.readString(root.resolve("manifest.json")))
                .getAsJsonObject();
    }

    private static void write(Path root, JsonObject document) throws IOException {
        Files.writeString(root.resolve("manifest.json"), new Gson().toJson(document));
    }
}
