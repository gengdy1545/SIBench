package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import io.pixelsdb.pixels.sink.SinkProto;
import java.io.DataInputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Types;
import java.time.Duration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.Test;
import org.sibench.config.Engine;
import org.sibench.config.SibenchConfig;
import org.sibench.generation.PostgresDatabase;
import org.sibench.schema.SourceSchema;
import org.sibench.state.Directories;

/**
 * Eight real PG rows through COPY, JDBC, CDC and local Pixels files; no COS or target deployment.
 */
public class HybenchPixelsTypesCheck {
    @Test(timeout = 180_000)
    public void largeTransferIdAndIntIdentifiersReachPixels() throws Exception {
        Path root = Path.of("").toRealPath();
        String configured = System.getProperty("sibench.pixels.build");
        assertNotNull("Set sibench.pixels.build", configured);
        Path build = root.resolve(configured).toRealPath();
        var identity = PixelsBuild.verify(root, build);
        Path parent = Files.createDirectories(root.resolve("results/validation"));
        Path work = Files.createTempDirectory(parent, "hybench-identifiers-");
        System.out.println("Identifier validation: " + work);
        var source = SourceSchema.hybench(root.resolve("benchmark/HyBench-2024"));
        Path csv = Files.createDirectory(work.resolve("csv"));
        HybenchIdentifierFixture.write(csv);
        var prepared = PixelsInputs.prepare(source, csv, work.resolve("pixels-load"), 2);
        Path spec = Files.writeString(work.resolve("pixels-schema.tsv"), prepared.schema().text());
        var settings =
                new LinkedHashMap<>(
                        SibenchConfig.engine(
                                root,
                                SibenchConfig.read(root.resolve("config/sibench.yaml")),
                                Engine.PIXELS));
        var sourceSettings =
                new LinkedHashMap<>(
                        SibenchConfig.postgresSettings(
                                object(object(settings, "source"), "settings")));
        sourceSettings.putAll(
                Map.of(
                        "wal_level",
                        "logical",
                        "max_wal_senders",
                        "4",
                        "max_replication_slots",
                        "4"));
        var observations = new StringBuilder();
        try (var database =
                PostgresDatabase.create(
                        build.resolve("postgres/runtime"),
                        work.resolve("database"),
                        sourceSettings)) {
            try (var connection = database.connect("load")) {
                var counts = Hybench.load(connection, source.source(), csv);
                assertEquals(8, counts.size());
                assertTrue(counts.values().stream().allMatch(n -> n == 1));
                for (var table : source.tables()) {
                    try (var statement = connection.createStatement();
                            var rows = statement.executeQuery("SELECT * FROM " + table.name())) {
                        assertTrue(rows.next());
                        for (var id : HybenchIdentifierFixture.IDS.get(table.name()).entrySet()) {
                            boolean transferId =
                                    table.name().equals("transfer") && id.getKey().equals("id");
                            assertEquals(
                                    transferId ? Types.BIGINT : Types.INTEGER,
                                    rows.getMetaData().getColumnType(rows.findColumn(id.getKey())));
                            long value = rows.getLong(id.getKey());
                            assertEquals(id.getValue().longValue(), value);
                            observations
                                    .append(table.name())
                                    .append('\t')
                                    .append(id.getKey())
                                    .append('\t')
                                    .append(value)
                                    .append('\n');
                        }
                        assertFalse(rows.next());
                    }
                }
                for (String table : List.of("transfer", "checking", "loanapps", "loantrans")) {
                    try (var statement = connection.createStatement();
                            var rows =
                                    statement.executeQuery(
                                            "SELECT nextval('" + table + "_id_seq')")) {
                        assertTrue(rows.next());
                        assertEquals(
                                table.equals("transfer") ? 6_000_000_001L : 600_000_001L,
                                rows.getLong(1));
                    }
                }
                CdcPreparation.prepareSource(connection, source);
            }
            CdcPreparation.createSlot(database, source);
            try (var capture =
                    CdcCapture.start(
                            build,
                            settings,
                            work.resolve("sink"),
                            spec,
                            database.port(),
                            work.resolve("cdc"))) {
                CdcPreparation.awaitSlot(database, capture.process(), capture::check);
                try (var connection = database.connect("update")) {
                    connection.setAutoCommit(false);
                    for (var table : source.tables()) {
                        String primary =
                                table.indexes().stream()
                                        .filter(SourceSchema.Index::primary)
                                        .findFirst()
                                        .orElseThrow()
                                        .column();
                        String column =
                                switch (table.name()) {
                                    case "customer", "company" -> "loan_balance";
                                    case "savingaccount", "checkingaccount" -> "balance";
                                    default -> "amount";
                                };
                        try (var statement =
                                connection.prepareStatement(
                                        "UPDATE "
                                                + table.name()
                                                + " SET "
                                                + column
                                                + "="
                                                + column
                                                + "+1 WHERE "
                                                + primary
                                                + "=?")) {
                            long key = HybenchIdentifierFixture.IDS.get(table.name()).get(primary);
                            if (table.name().equals("transfer")) statement.setLong(1, key);
                            else statement.setInt(1, Math.toIntExact(key));
                            assertEquals(1, statement.executeUpdate());
                        }
                    }
                    connection.commit();
                }
                CdcPreparation.marker(database, capture, 1);
                capture.finish();
                assertEquals(new CdcInput.Counts(2, 9, 8, 1), capture.counts());
            }
        }
        Files.writeString(work.resolve("postgres-identifiers.tsv"), observations);
        var seen = new HashSet<String>();
        try (var files = Files.list(work.resolve("cdc"))) {
            for (Path file : files.filter(p -> p.toString().endsWith(".proto")).sorted().toList()) {
                try (var input = new DataInputStream(Files.newInputStream(file))) {
                    while (input.available() > 0) {
                        int kind = input.readInt(), size = input.readInt();
                        byte[] bytes = input.readNBytes(size);
                        assertEquals(size, bytes.length);
                        if (kind == -1) continue;
                        var row = SinkProto.RowRecord.parseFrom(bytes);
                        String name = row.getSource().getTable();
                        if (name.equals("sibench_marker")) continue;
                        assertTrue("Duplicate CDC table " + name, seen.add(name));
                        assertTrue(row.hasBefore());
                        assertTrue(row.hasAfter());
                        var table =
                                source.tables().stream()
                                        .filter(t -> t.name().equals(name))
                                        .findFirst()
                                        .orElseThrow();
                        for (var id : HybenchIdentifierFixture.IDS.get(name).entrySet()) {
                            int ordinal =
                                    table.columns().stream()
                                            .map(SourceSchema.Column::name)
                                            .toList()
                                            .indexOf(id.getKey());
                            for (var image : List.of(row.getBefore(), row.getAfter())) {
                                byte[] value = image.getValues(ordinal).getValue().toByteArray();
                                boolean transferId =
                                        name.equals("transfer") && id.getKey().equals("id");
                                assertEquals(
                                        name + "." + id.getKey(),
                                        transferId ? Long.BYTES : Integer.BYTES,
                                        value.length);
                                assertEquals(
                                        id.getValue().longValue(),
                                        transferId
                                                ? ByteBuffer.wrap(value).getLong()
                                                : ByteBuffer.wrap(value).getInt());
                            }
                        }
                    }
                }
            }
        }
        assertEquals(HybenchIdentifierFixture.IDS.keySet(), seen);
        Path classes = Files.createDirectory(work.resolve("classes"));
        String jar = build.resolve("jars/pixels-cli.jar").toString();
        var compiled =
                NativeProcess.run(
                        "compile",
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin/javac").toString(),
                                "--release",
                                "17",
                                "-cp",
                                jar,
                                "-d",
                                classes.toString(),
                                root.resolve("src/test/native/pixels/IdentifierColumnarProbe.java")
                                        .toString()),
                        Map.of(),
                        work,
                        work,
                        Duration.ofSeconds(30));
        assertEquals(Files.readString(compiled.err()) + compiled.stdout(), 0, compiled.exit());
        var probe =
                NativeProcess.run(
                        "columnar",
                        List.of(
                                Path.of(System.getProperty("java.home"), "bin/java").toString(),
                                "-Xmx256m",
                                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                                "-cp",
                                classes + ":" + jar,
                                "org.sibench.pixels.IdentifierColumnarProbe",
                                work.toString()),
                        Map.of(
                                "PIXELS_CONFIG",
                                build.resolve("defaults/pixels.properties").toString()),
                        work,
                        work,
                        Duration.ofSeconds(30));
        assertEquals(Files.readString(probe.err()) + probe.stdout(), 0, probe.exit());
        assertTrue(
                probe.stdout()
                        .contains(
                                "PASSED: 8 Pixels files, 1 bigint and 17 int identifier columns"));
        Files.writeString(
                work.resolve("acceptance.json"),
                new com.google.gson.GsonBuilder()
                        .setPrettyPrinting()
                        .create()
                        .toJson(
                                Map.of(
                                        "status",
                                        "passed",
                                        "scope",
                                        "PostgreSQL COPY/JDBC/CDC and local Pixels file/primary-key encoding; no target deployment",
                                        "identifiers",
                                        HybenchIdentifierFixture.IDS,
                                        "build",
                                        identity,
                                        "source_files",
                                        source.fingerprints())));
        Directories.deleteTree(work.resolve("database/data"));
    }
}
