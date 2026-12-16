package org.sibench.capture;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import com.google.gson.GsonBuilder;
import java.nio.file.*;
import java.util.*;
import org.junit.Test;
import org.sibench.replay.ReplayTestSupport;
import org.sibench.trace.TraceManifest;

/**
 * Explicit real upstream A/B/C/F/D/E generation and independent replay; the native database is
 * discarded.
 */
public class RocksGenerationCheck {
    @Test
    public void upstreamApiExportsFinalTraceWithoutNativeData() throws Exception {
        generate();
    }

    private void generate() throws Exception {
        Path root = Path.of("").toRealPath();
        String runtime = System.getProperty("sibench.rocksdb.build"),
                client = System.getProperty("sibench.ycsb.build");
        assertNotNull("Set sibench.rocksdb.build", runtime);
        assertNotNull("Set sibench.ycsb.build", client);
        Path run =
                Files.createTempDirectory(
                        root.resolve("results/capture"), "rocks-generation-check-");
        var document = org.sibench.config.BenchmarkFixtures.profile("ycsb");
        var n = object(document, "native");
        n.put("recordcount", 1000);
        n.put("build_directory", client);
        var workloads = object(n, "workloads");
        for (String name : workloads.keySet()) {
            var workload = object(workloads, name);
            workload.put("operationcount", 320);
            workloads.put(name, workload);
        }
        n.put("workloads", workloads);
        document.put("native", n);
        document.put("trace", Map.of("secondary_indexes", false, "workload_requests", 2400));
        document.put(
                "artifacts",
                Map.of("directory", root.relativize(run.resolve("generated")).toString()));
        var json = new GsonBuilder().setPrettyPrinting().create();
        Path profile = run.resolve("profile.json");
        Files.writeString(profile, json.toJson(document));
        Path engine = run.resolve("rocksdb.json");
        Files.writeString(
                engine,
                json.toJson(
                        Map.of(
                                "schema_version",
                                1,
                                "purpose",
                                "engine",
                                "engine",
                                "rocksdb",
                                "build_directory",
                                runtime,
                                "cache_bytes",
                                32L << 20,
                                "write_buffer_bytes",
                                4L << 20,
                                "background_jobs",
                                2)));
        var selections = new LinkedHashMap<String, Object>();
        for (String workload : workloads.keySet()) {
            String name = "ycsb-" + workload.charAt(workload.length() - 1);
            var entry =
                    org.sibench.config.BenchmarkFixtures.entry(
                            profile, "rocksdb", run.resolve("traces").resolve(name), workload);
            selections.put(name, entry);
        }
        Path config = run.resolve("runtime.json");
        Files.writeString(
                config,
                json.toJson(
                        Map.of(
                                "schema_version",
                                1,
                                "purpose",
                                "sibench",
                                "benchmarks",
                                selections,
                                "engines",
                                Map.of("rocksdb", engine.toString()))));
        var results = Generation.run(root, config);
        var names =
                List.of(
                        "workloada",
                        "workloadb",
                        "workloadc",
                        "workloadf",
                        "workloadd",
                        "workloade");
        assertEquals(names.size(), results.size());
        String initialIdentity = null, baselineIdentity = null;
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            var result = results.get(i);
            Path output = run.resolve("generated/" + name);
            assertEquals(1000L, result.get("baseline_rows"));
            assertEquals(1000L, result.get("baseline_operations"));
            assertEquals("primary_only", result.get("secondary_index_coverage"));
            var evidence = object(result, "source_evidence");
            var initial = object(evidence, "initial_state");
            if (initialIdentity == null) {
                initialIdentity = (String) initial.get("physical_sha256");
                baselineIdentity = (String) result.get("baseline_trace_sha256");
            }
            assertEquals(initialIdentity, initial.get("physical_sha256"));
            assertEquals(baselineIdentity, result.get("baseline_trace_sha256"));
            assertEquals(baselineIdentity, initial.get("baseline_trace_sha256"));
            var budget = object(evidence, "request_budget");
            assertTrue(((Number) budget.get("effective_requests")).longValue() >= 2400);
            assertFalse(budget.containsKey("stages"));
            assertTrue(evidence.containsKey("batches"));
            long sourceReads = 0;
            try (var batches = Files.list(output.resolve("workload"))) {
                for (Path batch : batches.toList()) {
                    var summary = parse(Files.readString(batch.resolve("summary.json")));
                    for (String kind : List.of("READ", "SCAN"))
                        if (summary.containsKey(kind))
                            sourceReads +=
                                    ((Number) object(summary, kind).get("Operations")).longValue();
                    var arguments =
                            com.google.gson.JsonParser.parseString(
                                            Files.readString(batch.resolve("arguments.json")))
                                    .getAsJsonArray();
                    assertTrue(
                            arguments.asList().stream()
                                    .anyMatch(a -> a.getAsString().endsWith("workloads/" + name)));
                    assertFalse(
                            arguments.asList().stream()
                                    .anyMatch(a -> a.getAsString().startsWith("sibench.seed=")));
                }
            }
            var file = object(object(result, "proto_files"), "workload");
            var statistics = object(file, "statistics");
            var types = object(statistics, "request_types");
            assertEquals(
                    sourceReads,
                    ((Number) types.getOrDefault("get", 0L)).longValue()
                            + ((Number) types.getOrDefault("scan", 0L)).longValue());
            if (name.equals("workloadc")) {
                assertEquals(
                        Map.of("get", budget.get("effective_requests")),
                        statistics.get("request_types"));
            }
            Path trace = run.resolve("traces/ycsb-" + name.charAt(name.length() - 1));
            assertFalse(Files.exists(trace.resolve("INCOMPLETE")));
            assertEquals(
                    "passed",
                    org.sibench.replay.ReferenceReplay.run(
                                    trace,
                                    ReplayTestSupport.fullReplay(false),
                                    output.resolve("reference.json"))
                            .get("status"));
            var replay =
                    new org.sibench.replay.ReplayConfig(
                            false, 0, 0, 0, 0, 2, 64, 10, 1, 1 << 20, Optional.empty());
            assertEquals(
                    "passed",
                    org.sibench.adapters.IndexTestSupport.replay(
                                    trace,
                                    replay,
                                    output.resolve("index"),
                                    org.sibench.adapters.ValueKind.ROW_ID,
                                    output.resolve("replay.json"))
                            .get("status"));
            assertFalse(TraceManifest.read(trace).has("native_data"));
            assertFalse(Files.exists(output.resolve("database")));
        }
        assertTrue(Files.exists(run.resolve("generated/workloadc")));
        assertFalse(Files.exists(run.resolve("generated/initial")));
        assertTrue(Files.isRegularFile(run.resolve("generated/traces.json")));
        var rejected =
                assertThrows(IllegalArgumentException.class, () -> Generation.run(root, config));
        assertTrue(rejected.getMessage().contains("already exists"));
    }
}
