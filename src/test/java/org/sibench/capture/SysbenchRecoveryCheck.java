package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;
import org.sibench.config.Engine;
import org.sibench.generation.PostgresDatabase;
import org.sibench.state.Directories;

/**
 * Real PostgreSQL oracle for interrupted exports; no fault switch in the production capture path.
 */
public class SysbenchRecoveryCheck {
    @Test(timeout = 240_000)
    public void recoversExactBaselineAndRejectsWrongOrAlreadyCapturedSources() throws Exception {
        Path root = Path.of("").toRealPath();
        String build = System.getProperty("sibench.pixels.build"),
                client = System.getProperty("sibench.sysbench.build");
        assertNotNull(build);
        assertNotNull(client);
        Path work =
                Files.createTempDirectory(
                        root.resolve("results/capture"), "sysbench-recovery-check-");
        var profile = parse(Files.readString(root.resolve("config/benchmark/sysbench.yaml")));
        var n = object(profile, "native");
        n.putAll(
                Map.of(
                        "tables",
                        2,
                        "table-size",
                        50,
                        "threads",
                        1,
                        "prepare_threads",
                        1,
                        "build_directory",
                        client,
                        "timeout_minutes",
                        3));
        n.put(
                "workloads",
                Map.of(
                        "writes",
                        Map.of(
                                "script",
                                "oltp_read_write",
                                "events",
                                10,
                                "rand-zipfian-exp",
                                0.99,
                                "point-selects",
                                0,
                                "range-selects",
                                false)));
        Path old = work.resolve("old"),
                next = work.resolve("next"),
                benchmark = work.resolve("sysbench.yaml");
        profile.put("native", n);
        profile.put("artifacts", Map.of("directory", old.toString()));
        var yaml = new org.yaml.snakeyaml.Yaml();
        Files.writeString(benchmark, yaml.dump(profile));
        var engine =
                new LinkedHashMap<>(
                        parse(Files.readString(root.resolve("config/engine/pixels/pixels.yaml"))));
        engine.put("build_directory", build);
        engine.put("jvm", PixelsTestConfig.jvmFiles(work));
        engine.put("properties", root.resolve("config/engine/pixels/pixels.properties").toString());
        engine.put(
                "sink_properties",
                root.resolve("config/engine/pixels/pixels-sink.properties").toString());
        Path enginePath = work.resolve("pixels.yaml"), config = work.resolve("runtime.yaml");
        Files.writeString(enginePath, yaml.dump(engine));
        Files.writeString(
                config,
                yaml.dump(
                        Map.of(
                                "schema_version",
                                1,
                                "purpose",
                                "sibench",
                                "benchmarks",
                                Map.of(
                                        "sysbench",
                                        org.sibench.config.BenchmarkFixtures.entry(
                                                benchmark,
                                                "postgres",
                                                work.resolve("trace"),
                                                "writes")),
                                "engines",
                                Map.of("pixels", enginePath.toString()))));
        var prior = CdcPreparation.plan(root, config);
        var input = prior.inputs().get(0);
        Files.createDirectory(old);
        Path csv = Files.createDirectories(old.resolve("baseline-input/baseline"));
        byte[][] expected = new byte[2][];
        var settings =
                Map.of(
                        "fsync",
                        "off",
                        "shared_buffers",
                        "64MB",
                        "wal_level",
                        "logical",
                        "max_wal_senders",
                        "4",
                        "max_replication_slots",
                        "4");
        try (var database =
                PostgresDatabase.create(
                        root.resolve(build).resolve("postgres/runtime"),
                        old.resolve("database"),
                        settings)) {
            PostgresSysbench.cdc(prior, input, database, old.resolve("load"), true, () -> {});
            try (var connection = database.connect("export")) {
                CdcRecovery.requireBeforeCapture(connection);
                for (int i = 1; i <= 2; i++) {
                    var bytes = new java.io.ByteArrayOutputStream();
                    connection
                            .unwrap(org.postgresql.PGConnection.class)
                            .getCopyAPI()
                            .copyOut(
                                    "COPY sbtest" + i + " (id,k,c,pad) TO STDOUT WITH (FORMAT CSV)",
                                    bytes);
                    expected[i - 1] = bytes.toByteArray();
                    Files.write(csv.resolve("sbtest" + i + ".csv"), expected[i - 1]);
                }
                assertTrue(
                        SysbenchInputs.compareRetained(
                                        connection, "sbtest1", csv.resolve("sbtest1.csv"))
                                .complete());
                Path partial = csv.resolve("sbtest2.csv");
                Files.write(partial, java.util.Arrays.copyOf(expected[1], expected[1].length / 2));
                assertFalse(
                        SysbenchInputs.compareRetained(connection, "sbtest2", partial).complete());
                byte[] corrupt = expected[0].clone();
                corrupt[10] ^= 1;
                Path wrong = work.resolve("wrong.csv");
                Files.write(wrong, corrupt);
                try (var sql = connection.createStatement()) {
                    sql.execute("CREATE TABLE sibench_marker(id bigint)");
                }
                assertThrows(
                        IllegalArgumentException.class,
                        () -> CdcRecovery.requireBeforeCapture(connection));
                try (var sql = connection.createStatement()) {
                    sql.execute("DROP TABLE sibench_marker");
                }
                // A failed COPY invalidates this connection; production closes the failed recovery.
                assertThrows(
                        Exception.class,
                        () -> SysbenchInputs.compareRetained(connection, "sbtest1", wrong));
            }
        }
        OutputFiles.json(
                old.resolve("effective-config.json"), Generation.effectiveConfig(prior, input));
        OutputFiles.json(
                old.resolve("engine-build.json"), prior.engines().get(Engine.PIXELS).identity());
        OutputFiles.json(old.resolve("client-build.json"), input.buildIdentity());
        profile.put("artifacts", Map.of("directory", next.toString()));
        Files.writeString(benchmark, yaml.dump(profile));
        var plan = CdcPreparation.plan(root, config);
        Files.createDirectory(old.resolve("cdc"));
        assertThrows(IllegalArgumentException.class, () -> CdcRecovery.verify(plan, old, old));
        Files.delete(old.resolve("cdc"));
        CdcPreparation.recover(root, config, old, old);
        var verified = CdcInput.open(next);
        assertTrue(verified.counts().transactions() >= 11);
        assertEquals("passed", CdcInput.check(next, 10L).get("status"));
        for (int i = 1; i <= 2; i++)
            assertArrayEquals(
                    expected[i - 1],
                    Files.readAllBytes(
                            next.resolve("baseline-input/baseline/sbtest" + i + ".csv")));
        assertFalse(Files.exists(csv.resolve("sbtest1.csv")));
        assertTrue(Files.exists(csv.resolve("sbtest2.csv")));
        assertTrue(Files.exists(old.resolve("recovery-claim.json")));
        assertFalse(Files.exists(old.resolve("database/data")));
        assertFalse(Files.exists(next.resolve("database/data")));
        assertThrows(IllegalArgumentException.class, () -> CdcRecovery.verify(plan, old, old));
        Directories.deleteTree(work);
    }
}
