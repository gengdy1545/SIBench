package org.sibench.schema;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import org.junit.Test;
import org.sibench.config.ConfigValues;
import org.sibench.trace.IndexCatalog;

public class SourceSchemaTest {
    @Test
    public void capturedDdlUsesBoundBytesAndRecordedSourceIdentity() throws Exception {
        Path directory = Files.createTempDirectory("sibench-captured-ddl-");
        Path ddl =
                Files.writeString(
                        directory.resolve("schema.sql"), "CREATE TABLE a(id int PRIMARY KEY);\n");
        try {
            String digest = org.sibench.config.Digests.sha256(ddl);
            var source = SourceSchema.captured(ddl, "captured-source", digest, "hybench");
            assertEquals("captured-source", source.sourceCommit());
            assertEquals("a", source.tables().get(0).name());
            Files.writeString(ddl, "CREATE TABLE b(id int PRIMARY KEY);\n");
            assertThrows(
                    IOException.class,
                    () -> SourceSchema.captured(ddl, "captured-source", digest, "hybench"));
        } finally {
            Files.delete(ddl);
            Files.delete(directory);
        }
    }

    @Test(timeout = 60_000)
    public void gitStderrStaysOutOfValuesAndExplainsFailures() throws Exception {
        Path directory = Files.createTempDirectory("sibench-git-");
        // More stderr than a pipe buffers: reading the streams in sequence would block forever.
        Path git =
                Files.writeString(
                        directory.resolve("git"),
                        "#!/bin/sh\necho value\n"
                                + "if [ \"$1\" = 0 ]; then echo 'warning: unable to access ignore' >&2; head -c 1048576 /dev/zero >&2\n"
                                + "else echo 'fatal: not a git repository' >&2; fi\nexit \"$1\"\n");
        try {
            assertTrue(git.toFile().setExecutable(true));
            assertEquals("value", SourceSchema.stdout(List.of(git.toString(), "0")));
            var failure =
                    assertThrows(
                            IOException.class,
                            () -> SourceSchema.stdout(List.of(git.toString(), "1")));
            // The failure keeps the exit status and the child's own diagnostic.
            assertTrue(
                    failure.getMessage(),
                    failure.getMessage().contains("exit 1")
                            && failure.getMessage().contains("fatal: not a git repository"));
        } finally {
            Files.delete(git);
            Files.delete(directory);
        }
    }

    static Map<String, Object> config(String path) throws IOException {
        return ConfigValues.parse(Files.readString(Path.of(path)));
    }

    static SourceSchema read(String path) throws Exception {
        return SourceSchema.read(Path.of(""), config(path));
    }

    @Test
    public void pinnedHybenchCoversAllColumnsIndexesAndSequenceDefaults() throws Exception {
        SourceSchema schema = read("src/test/resources/config/hybench_sf1.yaml");
        assertEquals(8, schema.tables().size());
        assertEquals(13, schema.secondaryOrder().size());
        assertEquals(2, schema.fingerprints().size());
        var transfer =
                schema.tables().stream()
                        .filter(t -> t.name().equals("transfer"))
                        .findFirst()
                        .orElseThrow();
        assertEquals(7, transfer.columns().size());
        assertEquals(
                new SourceSchema.DefaultValue("sequence", "transfer_id_seq"),
                transfer.columns().get(0).defaultValue());
        assertEquals(
                new SourceSchema.DefaultValue("current_timestamp", ""),
                transfer.columns().get(6).defaultValue());
        assertEquals("character(10)", transfer.columns().get(4).type());
        assertTrue(transfer.columns().get(4).nullable());
        IndexCatalog catalog = IndexCatalog.fromSchema(schema);
        assertEquals("idx_loanapps_1", catalog.definitions().get(8).name());
        assertEquals("idx_ca_1", catalog.definitions().get(20).name());
    }

    @Test
    public void ycsbUsesConfiguredFieldCountAndStringPrimaryWithoutInventedSecondary()
            throws Exception {
        SourceSchema schema = read("src/test/resources/config/ycsb_1k.yaml");
        assertEquals(1, schema.tables().size());
        var table = schema.tables().get(0);
        assertEquals(11, table.columns().size());
        assertEquals("character varying", table.columns().get(0).type());
        assertFalse(table.columns().get(0).nullable());
        assertEquals("blob", table.columns().get(1).type());
        assertTrue(table.columns().get(1).nullable());
        assertEquals(1, table.indexes().size());
        IndexCatalog catalog = IndexCatalog.fromSchema(schema);
        assertEquals(
                org.sibench.trace.IndexKey.ofText("user010 "),
                catalog.named("usertable_pkey").encode("user010 "));
        assertTrue(catalog.secondary(1).isEmpty());
        var config = config("src/test/resources/config/ycsb_1k.yaml");
        var nativeConfig = ConfigValues.object(config, "native");
        nativeConfig.put("fieldcount", 3);
        config.put("native", nativeConfig);
        assertEquals(4, SourceSchema.read(Path.of(""), config).tables().get(0).columns().size());
    }

    @Test
    public void sysbenchResolvesAllConfiguredTableNamespacesAndAutoIncrementOption()
            throws Exception {
        var manyTables = config("src/test/resources/config/sysbench_2k.yaml");
        var parameters = ConfigValues.object(manyTables, "native");
        parameters.put("tables", 100);
        manyTables.put("native", parameters);
        SourceSchema schema = SourceSchema.read(Path.of(""), manyTables);
        assertEquals(100, schema.tables().size());
        assertEquals(200, IndexCatalog.fromSchema(schema).definitions().size());
        assertEquals("k_100", schema.tables().get(99).indexes().get(1).name());
        assertEquals(
                new SourceSchema.DefaultValue("sequence", "sbtest100_id_seq"),
                schema.tables().get(99).columns().get(0).defaultValue());
        assertEquals(
                org.sibench.trace.IndexKey.ofInt(10),
                IndexCatalog.fromSchema(schema).named("k_100").encode("010"));
        var config = config("src/test/resources/config/sysbench_2k.yaml");
        var nativeConfig = ConfigValues.object(config, "native");
        nativeConfig.put("tables", 2);
        nativeConfig.put("auto-inc", false);
        config.put("native", nativeConfig);
        SourceSchema changed = SourceSchema.read(Path.of(""), config);
        assertEquals(2, changed.tables().size());
        assertEquals(
                SourceSchema.DefaultValue.none(),
                changed.tables().get(0).columns().get(0).defaultValue());
    }

    @Test
    public void sourcesOutsideTheirGitlinkFailExplicitly() throws Exception {
        var config = config("src/test/resources/config/ycsb_1k.yaml");
        var source = ConfigValues.object(config, "source");
        source.put("path", "benchmark");
        config.put("source", source);
        assertThrows(Exception.class, () -> SourceSchema.read(Path.of(""), config));
    }

    @Test
    public void ddlGrammarParsesCommentsButRejectsUnsupportedOrTruncatedDefinitions()
            throws Exception {
        String ddl = "/* table */ CREATE TABLE example(id int PRIMARY KEY, value char(10));";
        var parsed = SimpleDdl.read(ddl, "-- index\nCREATE INDEX idx_value ON example(value);");
        assertEquals("character(10)", parsed.tables().get(0).columns().get(1).type());
        for (String sql :
                List.of(
                        "CREATE UNIQUE INDEX x ON example(value);",
                        "CREATE INDEX x ON example(id,value);",
                        "CREATE INDEX x ON example(lower(value));",
                        "CREATE INDEX x ON example(value) WHERE id>0;",
                        "CREATE INDEX x ON example(value DESC);",
                        "CREATE INDEX x ON example(value) INCLUDE (id);",
                        "CREATE INDEX x ON example USING hash(value);",
                        "CREATE INDEX x ON example(value",
                        "ALTER TABLE example ADD COLUMN other int;",
                        "ALTER TABLE example ALTER COLUMN id SET DEFAULT 1;",
                        "CREATE SEQUENCE IF NOT EXISTS example_id_seq;"))
            assertThrows(IOException.class, () -> SimpleDdl.read(ddl, sql));
        assertThrows(IOException.class, () -> SimpleDdl.read(ddl + "/*", ""));
        assertThrows(
                IOException.class,
                () -> SimpleDdl.read(ddl, "CREATE INDEX x ON example(missing);"));
    }
}
