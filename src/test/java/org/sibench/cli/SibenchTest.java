package org.sibench.cli;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.gson.JsonParser;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.Test;

public class SibenchTest {
    @org.junit.Rule
    public org.junit.rules.TemporaryFolder temporary = new org.junit.rules.TemporaryFolder();

    @Test
    public void staticPixelsCommandUsesInputsWithoutBenchmarkProfiles() throws Exception {
        Path root = temporary.getRoot().toPath();
        var settings =
                org.sibench.config.ConfigValues.object(
                        org.sibench.config.SibenchConfig.read(Path.of("config/sibench.yaml")),
                        "pixels_experiment");
        settings.put("updates", false);
        // A static experiment applies no updates, so it carries neither an operation target nor a
        // minimum.
        settings.put("workload_requests", 0);
        settings.put("minimum_workload_requests", 0);
        for (boolean trace : new boolean[] {false, true})
            for (boolean configured : new boolean[] {false, true}) {
                settings.put("trace", trace);
                var runtime =
                        new java.util.LinkedHashMap<String, Object>(
                                java.util.Map.of(
                                        "schema_version",
                                        1,
                                        "purpose",
                                        "sibench",
                                        "pixels_experiment",
                                        settings));
                if (configured)
                    runtime.put(
                            "benchmarks",
                            java.util.Map.of(
                                    "hybench",
                                    org.sibench.config.BenchmarkFixtures.entry(
                                            root.resolve("missing-profile.yaml"),
                                            "postgres",
                                            root.resolve("trace"),
                                            "xp")));
                java.nio.file.Files.writeString(
                        root.resolve("runtime.json"), new com.google.gson.Gson().toJson(runtime));
                var output = new ByteArrayOutputStream();
                var errors = new ByteArrayOutputStream();
                try (var out = new PrintStream(output);
                        var err = new PrintStream(errors)) {
                    assertEquals(
                            1,
                            Sibench.run(
                                    new String[] {
                                        "pixels-experiment",
                                        "--root",
                                        root.toString(),
                                        "runtime.json",
                                        "missing-baseline",
                                        "output"
                                    },
                                    out,
                                    err));
                }
                assertTrue(
                        errors.toString(StandardCharsets.UTF_8),
                        errors.toString(StandardCharsets.UTF_8).contains("missing-baseline"));
                assertEquals(0, output.size());
            }
    }

    @Test
    public void producesJsonForAllProfiles() {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        ByteArrayOutputStream errors = new ByteArrayOutputStream();
        try (PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
                PrintStream err = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
            assertEquals(
                    0,
                    Sibench.run(
                            new String[] {
                                "inspect-scale", "--root", Path.of("").toAbsolutePath().toString()
                            },
                            out,
                            err));
            var report =
                    JsonParser.parseString(output.toString(StandardCharsets.UTF_8))
                            .getAsJsonObject();
            assertEquals("profiles_valid", report.get("status").getAsString());
            assertEquals(
                    org.sibench.workloads.ScaleInspector.DEFAULT_PROFILES.size(),
                    report.getAsJsonArray("profiles").size());
            assertEquals(0, errors.size());
        }
    }

    @Test
    public void replayCheckIdentifiesTheValidatedTraceWithoutLoadingSourceProfiles()
            throws Exception {
        Path root = temporary.getRoot().toPath();
        var trace = org.sibench.adapters.IndexTestSupport.trace(temporary.newFolder().toPath());
        var runtime =
                java.util.Map.of(
                        "schema_version",
                        1,
                        "purpose",
                        "sibench",
                        "benchmarks",
                        java.util.Map.of(
                                "input",
                                org.sibench.config.BenchmarkFixtures.entry(
                                        root.resolve("missing-source.yaml"),
                                        "postgres",
                                        root.relativize(trace),
                                        "oltp_read_write")),
                        "target",
                        java.util.Map.of("secondary_indexes", java.util.Map.of("enabled", false)),
                        "replay",
                        java.util.Map.of(
                                "client_count",
                                1,
                                "max_in_flight",
                                8,
                                "request_timeout_seconds",
                                5,
                                "write_batch_operations",
                                1,
                                "write_batch_bytes",
                                1024));
        java.nio.file.Files.writeString(
                root.resolve("runtime.json"), new com.google.gson.Gson().toJson(runtime));
        var output = new ByteArrayOutputStream();
        var errors = new ByteArrayOutputStream();
        try (var out = new PrintStream(output);
                var err = new PrintStream(errors)) {
            assertEquals(
                    errors.toString(),
                    0,
                    Sibench.run(
                            new String[] {
                                "check-replay", "--root", root.toString(), "runtime.json", "input"
                            },
                            out,
                            err));
        }
        var report =
                JsonParser.parseString(output.toString(StandardCharsets.UTF_8)).getAsJsonObject();
        assertEquals("trace_integrity_and_supply_valid", report.get("status").getAsString());
        assertEquals(trace.toRealPath().toString(), report.get("trace_directory").getAsString());
    }

    @Test
    public void reportsFailuresWithoutPartialJson() {
        String[][] invalid = {
            {"inspect-scale", "missing.yaml"},
            {"inspect-scale", "--root"},
            {"inspect-scale", "--unknown"},
            {"generate"},
            {"generate", "missing-config.yaml"},
            {"check-replay", "config/sibench.yaml", "missing-trace"},
            {"inspect-scale", "src/test/resources/config/ycsb_1k.yaml", "missing.yaml"}
        };
        for (String[] args : invalid) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            ByteArrayOutputStream errors = new ByteArrayOutputStream();
            try (PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
                    PrintStream err = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
                assertEquals(1, Sibench.run(args, out, err));
                assertEquals(0, output.size());
                assertTrue(errors.size() > 0);
                if (java.util.Arrays.asList(args).contains("--unknown"))
                    assertTrue(
                            errors.toString(StandardCharsets.UTF_8)
                                    .contains("Unknown option: --unknown"));
            }
        }
    }

    @Test
    public void argumentCountsFollowEachCommandsUsageBeforeAnyWork() {
        String[][] invalid = {
            {"generate"},
            {"generate", "a.yaml", "b.yaml"},
            {"check-cdc-input", "input", "1", "extra"},
            {"pixels-experiment", "config", "baseline"},
            {"pixels-experiment", "config", "cdc", "baseline", "output", "extra"},
            {"count-access-keys"}
        };
        for (String[] args : invalid) {
            var output = new ByteArrayOutputStream();
            var errors = new ByteArrayOutputStream();
            try (var out = new PrintStream(output, true, StandardCharsets.UTF_8);
                    var err = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
                assertEquals(1, Sibench.run(args, out, err));
                assertEquals(0, output.size());
                assertTrue(
                        errors.toString(StandardCharsets.UTF_8),
                        errors.toString(StandardCharsets.UTF_8).contains(args[0] + " requires "));
            }
        }
    }

    @Test
    public void rejectsUnknownCommandsEvenForHelp() {
        for (String[] args : new String[][] {{"no-such-command"}, {"no-such-command", "--help"}}) {
            var output = new ByteArrayOutputStream();
            var errors = new ByteArrayOutputStream();
            try (var out = new PrintStream(output);
                    var err = new PrintStream(errors)) {
                assertEquals(1, Sibench.run(args, out, err));
                assertEquals(0, output.size());
                assertTrue(
                        errors.toString(StandardCharsets.UTF_8)
                                .contains("Unknown command: " + args[0]));
            }
        }
    }

    @Test
    public void showsGlobalAndCommandHelp() {
        for (String[] args : new String[][] {{}, {"--help"}, {"inspect-scale", "-h"}}) {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            ByteArrayOutputStream errors = new ByteArrayOutputStream();
            try (PrintStream out = new PrintStream(output, true, StandardCharsets.UTF_8);
                    PrintStream err = new PrintStream(errors, true, StandardCharsets.UTF_8)) {
                assertEquals(0, Sibench.run(args, out, err));
                assertTrue(output.toString(StandardCharsets.UTF_8).contains("Usage:"));
                assertEquals(0, errors.size());
            }
        }
    }
}
