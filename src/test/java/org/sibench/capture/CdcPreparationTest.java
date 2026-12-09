package org.sibench.capture;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import io.pixelsdb.pixels.sink.SinkProto;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CdcPreparationTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void rejectsMissingCdcSelectionBeforeLookingForNativeBuilds() throws Exception {
        Path root = Path.of("").toRealPath(), config = temporary.newFile().toPath();
        var entry =
                org.sibench.config.BenchmarkFixtures.entry(
                        Path.of("config/benchmark/ycsb.yaml"),
                        "rocksdb",
                        temporary.getRoot().toPath().resolve("trace"),
                        "workloada");
        Files.writeString(
                config,
                new org.yaml.snakeyaml.Yaml()
                        .dump(
                                Map.of(
                                        "schema_version",
                                        1,
                                        "purpose",
                                        "sibench",
                                        "benchmarks",
                                        Map.of("ycsb-a", entry),
                                        "engines",
                                        Map.of("rocksdb", "/missing/engine-config.yaml"))));
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> CdcPreparation.run(root, config, Path.of("/missing/csv-input")));
        assertTrue(
                failure.getMessage(),
                failure.getMessage().contains("requires exactly one selected benchmark entry"));
    }

    /**
     * Preparation binds CSV descriptors; the publication pass must reject changed retained
     * contents.
     */
    @Test
    public void retainedCsvContentMustMatchBeforePublication() throws Exception {
        for (boolean nested : new boolean[] {false, true})
            for (boolean change : new boolean[] {false, true}) {
                Path output = temporary.newFolder().toPath();
                Path source =
                        nested
                                ? Files.createDirectory(output.resolve("baseline-input"))
                                : temporary.newFolder().toPath();
                InputFixtures.csv(source);
                var csv = CsvInput.bind(source);
                if (nested) {
                    for (String field : List.of("schema", "source_ddl")) {
                        var descriptor = csv.manifest().getAsJsonObject(field);
                        Files.copy(
                                InputFiles.verified(source, descriptor),
                                output.resolve(descriptor.get("path").getAsString()));
                    }
                } else CsvInput.materialize(csv, output);
                int marker = Files.readAllLines(output.resolve("pixels-schema.tsv")).size();
                Path file = Files.createDirectory(output.resolve("cdc")).resolve("00000000.proto");
                try (var stream = new DataOutputStream(Files.newOutputStream(file))) {
                    frame(
                            stream,
                            -1,
                            SinkProto.TransactionMetadata.newBuilder()
                                    .setId("7")
                                    .setStatus(SinkProto.TransactionStatus.BEGIN)
                                    .build());
                    frame(
                            stream,
                            marker,
                            SinkProto.RowRecord.newBuilder()
                                    .setOp(SinkProto.OperationType.INSERT)
                                    .setSource(
                                            SinkProto.SourceInfo.newBuilder()
                                                    .setDb("postgres")
                                                    .setSchema("public")
                                                    .setTable("sibench_marker"))
                                    .setTransaction(
                                            SinkProto.TransactionInfo.newBuilder()
                                                    .setId("7")
                                                    .setTotalOrder(1)
                                                    .setDataCollectionOrder(1))
                                    .setAfter(
                                            SinkProto.RowValue.newBuilder()
                                                    .addValues(
                                                            SinkProto.ColumnValue.newBuilder()
                                                                    .setValue(
                                                                            ByteString.copyFrom(
                                                                                    new byte[8]))))
                                    .build());
                    frame(
                            stream,
                            -1,
                            SinkProto.TransactionMetadata.newBuilder()
                                    .setId("7")
                                    .setStatus(SinkProto.TransactionStatus.END)
                                    .setEventCount(1)
                                    .addDataCollections(
                                            SinkProto.DataCollection.newBuilder()
                                                    .setDataCollection("public.sibench_marker")
                                                    .setEventCount(1))
                                    .build());
                }
                var entry = InputFiles.file(output, file);
                Files.writeString(
                        output.resolve("cdc/files.json"),
                        "[{\"name\":\"00000000.proto\",\"bytes\":"
                                + entry.get("bytes")
                                + ",\"sha256\":\""
                                + entry.get("sha256").getAsString()
                                + "\",\"transactions\":1}]");
                var counts = new CdcInput.Counts(1, 1, 0, 1);
                if (!change) {
                    var manifest = CdcInput.publish(output, csv, counts, Map.of());
                    assertEquals(
                            csv.sha256(),
                            ((Map<?, ?>) manifest.get("source_evidence"))
                                    .get("csv_manifest_sha256"));
                    assertEquals("passed", CdcInput.check(output, null).get("status"));
                    if (nested) {
                        assertFalse(
                                "Nested CSVs must not need a materialized copy",
                                Files.exists(output.resolve("native")));
                        var retained =
                                CdcInput.open(output).manifest().getAsJsonObject("baseline_files");
                        for (var item : retained.entrySet())
                            assertTrue(
                                    item.getValue()
                                            .getAsJsonObject()
                                            .get("path")
                                            .getAsString()
                                            .startsWith("baseline-input/"));
                    }
                    continue;
                }
                // Change one byte without changing size: descriptor-only binding still accepts it.
                Path copy = (nested ? source : output).resolve("native/Data_1x/customer.csv");
                byte[] bytes = Files.readAllBytes(copy);
                bytes[0] = (byte) (bytes[0] == '1' ? '2' : '1');
                Files.write(copy, bytes);
                CsvInput.bind(source);
                assertThrows(
                        java.io.IOException.class,
                        () -> CdcInput.publish(output, csv, counts, Map.of()));
                assertFalse(Files.exists(output.resolve("manifest.json")));
            }
    }

    @Test
    public void separateInputDirectoryMustBeFreshAndCannotOverlapWorkingState() throws Exception {
        Path parent = temporary.getRoot().toPath().toRealPath();
        Path working = parent.resolve("working"), external = parent.resolve("external");
        assertEquals(working, CdcPreparation.inputDirectory(working, Map.of("source", Map.of())));
        assertEquals(
                external,
                CdcPreparation.inputDirectory(
                        working, Map.of("source", Map.of("input_directory", external.toString()))));
        assertFalse(Files.exists(working));
        assertFalse(Files.exists(external));
        for (Path overlapping : List.of(working, working.resolve("nested")))
            assertThrows(
                    java.io.IOException.class,
                    () ->
                            CdcPreparation.inputDirectory(
                                    working,
                                    Map.of(
                                            "source",
                                            Map.of("input_directory", overlapping.toString()))));
        assertThrows(
                java.io.IOException.class,
                () ->
                        CdcPreparation.inputDirectory(
                                working.resolve("nested"),
                                Map.of("source", Map.of("input_directory", working.toString()))));
        Files.createDirectory(external);
        Files.writeString(external.resolve("keep"), "existing input");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        CdcPreparation.inputDirectory(
                                working,
                                Map.of("source", Map.of("input_directory", external.toString()))));
        assertEquals("existing input", Files.readString(external.resolve("keep")));
    }

    private static void frame(
            DataOutputStream output, int key, com.google.protobuf.MessageLite message)
            throws java.io.IOException {
        output.writeInt(key);
        output.writeInt(message.getSerializedSize());
        output.write(message.toByteArray());
    }
}
