package org.sibench.capture;

import static org.sibench.config.ConfigValues.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.sibench.capture.postgres.PostgresCapture;
import org.sibench.capture.postgres.PostgresTrace;
import org.sibench.config.Digests;
import org.sibench.config.Engine;
import org.sibench.generation.NativeHistory;
import org.sibench.generation.PostgresDatabase;
import org.sibench.trace.IndexCatalog;

/**
 * One fresh PG cluster: native load, online index export, normal shutdown and Trace publication.
 */
final class PostgresGeneration {
    private PostgresGeneration() {}

    static Map<String, Object> generate(Generation.Plan plan, Generation.Input input)
            throws Exception {
        long started = System.nanoTime();
        Path output = input.output();
        Files.createDirectories(output.getParent());
        Files.createDirectory(output);
        Path sockets = Files.createTempDirectory("sibench-capture-"),
                endpoint = sockets.resolve("pg.sock");
        var build = plan.engines().get(Engine.POSTGRES);
        Path runtime = build.directory().resolve("runtime");
        var executor = Executors.newSingleThreadExecutor();
        Throwable primary = null;
        var timings = new LinkedHashMap<String, Double>();
        try (var capture =
                        new PostgresCapture(endpoint, output.resolve("pending"), 4L << 30, 262144);
                var database =
                        PostgresDatabase.create(
                                runtime,
                                output.resolve("database"),
                                endpoint,
                                org.sibench.config.SibenchConfig.postgresSettings(
                                        object(build.settings(), "settings")))) {
            try {
                OutputFiles.json(
                        output.resolve("effective-config.json"),
                        Generation.effectiveConfig(plan, input));
                OutputFiles.json(output.resolve("engine-build.json"), build.identity());
                OutputFiles.json(output.resolve("client-build.json"), input.buildIdentity());
                long loadStart = System.nanoTime();
                boolean hybench = input.selection().benchmark().equals("hybench");
                String url =
                        "jdbc:postgresql://127.0.0.1:"
                                + database.port()
                                + "/postgres?user=sibench&ApplicationName=sibench:hybench";
                try (var setup = database.connect("load-schema")) {
                    PostgresDatabase.unloggedTables(setup);
                }
                if (hybench) loadHybench(plan, input, database, output, url);
                else
                    PostgresSysbench.run(
                            plan.root(),
                            input.build(),
                            input.nativeConfig(),
                            database,
                            output.resolve("load"),
                            "oltp_read_write",
                            null);
                timings.put("native_load_seconds", seconds(loadStart));
                long baselineStart = System.nanoTime();
                var budget =
                        new RequestBudget(
                                Generation.requestTarget(input.document()), input.timeout());
                var trace =
                        new PostgresTrace(
                                output.resolve("trace"),
                                input.source(),
                                Generation.secondaryIndexes(input.document()),
                                budget);
                try (var setup = database.connect("baseline")) {
                    PostgresDatabase.finishLoad(setup);
                    // Mark loaded pages visible before copying keys, avoiding another wide-table
                    // scan.
                    try (var query = setup.createStatement()) {
                        for (var table : input.source().tables())
                            query.execute(
                                    "VACUUM ANALYZE "
                                            + "\""
                                            + table.name().replace("\"", "\"\"")
                                            + "\"");
                    }
                    setup.setAutoCommit(false);
                    NativeHistory.initialize(setup, Engine.POSTGRES);
                    for (var index : IndexCatalog.fromSchema(input.source()).definitions())
                        if (index.indexId() == 0)
                            NativeHistory.install(
                                    setup,
                                    Engine.POSTGRES,
                                    index.tableId(),
                                    "public",
                                    index.table(),
                                    index.column());
                    PostgresCapture.install(setup);
                    setup.commit();
                    Generation.requireRows(input.baselineRows(), trace.baseline(setup));
                    setup.commit();
                    setup.setAutoCommit(true);
                    try (var query = setup.createStatement()) {
                        query.execute("ANALYZE");
                    }
                }
                timings.put("baseline_indexes_and_maintenance_seconds", seconds(baselineStart));
                var projected =
                        executor.submit(
                                () -> {
                                    try (var control = database.connect("projection")) {
                                        control.setAutoCommit(false);
                                        trace.workload(control, capture);
                                    } catch (Exception failure) {
                                        capture.fail(failure);
                                        throw failure;
                                    }
                                    return null;
                                });
                long workloadStart = System.nanoTime();
                String workload = input.selection().singleWorkload();
                Path stage = Files.createDirectory(output.resolve("workload"));
                Path stop = stage.resolve("budget.stop");
                budget.begin(stop);
                var batches = new java.util.ArrayList<Map<String, Object>>();
                do {
                    budget.checkTime();
                    long before = budget.count();
                    Path batch = stage.resolve("batch-" + batches.size());
                    batches.add(
                            hybench
                                    ? runHybench(
                                            plan, input, database, capture, batch, workload, url,
                                            stop)
                                    : PostgresSysbench.run(
                                            plan.root(),
                                            input.build(),
                                            input.nativeConfig(),
                                            database,
                                            batch,
                                            workload,
                                            capture));
                    trace.awaitProjection(capture, input.timeout());
                    if (hybench && workload.equals("xp")) {
                        OutputFiles.json(
                                batch.resolve("query-coverage.json"), trace.queryCoverage());
                        requireIqCounts(batches, trace.iqQueries());
                    }
                    if (budget.enabled()) budget.requireProgress(before);
                } while (budget.enabled() && !budget.reached());
                budget.end();
                OutputFiles.json(output.resolve("request-budget.json"), budget.finish());

                try (var control = database.connect("source-drain")) {
                    capture.finishSources(control);
                }
                projected.get(input.timeout().toMillis(), TimeUnit.MILLISECONDS);
                timings.put("workload_and_export_seconds", seconds(workloadStart));
                // The Trace is complete without native rows: stop the cluster normally, publish,
                // then discard its data.
                long closeStart = System.nanoTime();
                database.close();
                timings.put("native_close_seconds", seconds(closeStart));
                var evidence =
                        Map.<String, Object>of(
                                "engine",
                                build.identity(),
                                "client",
                                input.buildIdentity(),
                                "batches",
                                batches,
                                "request_budget",
                                budget.finish(),
                                "effective_config_sha256",
                                Digests.sha256(output.resolve("effective-config.json")),
                                "baseline_rows",
                                input.baselineRows());
                var manifest =
                        Generation.publishThenDiscard(
                                () -> trace.publish(evidence), database.data(), timings);
                timings.put("total_seconds", seconds(started));
                OutputFiles.json(
                        output.resolve("result.json"),
                        Map.of(
                                "status",
                                "complete",
                                "trace",
                                input.selection().directory().toString(),
                                "timings",
                                timings));
                return manifest;
            } catch (Exception | Error failure) {
                capture.fail(failure);
                throw failure;
            }
        } catch (Exception | Error failure) {
            primary = failure;
            OutputFiles.failure(output, failure);
            throw failure;
        } finally {
            executor.shutdownNow();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS))
                    throw new java.io.IOException("PG projection worker did not stop");
                Files.deleteIfExists(endpoint);
                Files.deleteIfExists(sockets);
            } catch (Exception cleanup) {
                if (primary != null) primary.addSuppressed(cleanup);
                else throw cleanup;
            }
        }
    }

    /** Upstream CSVs are generated once and loaded with the same native DDL/COPY as PostgreSQL. */
    private static void loadHybench(
            Generation.Plan plan,
            Generation.Input input,
            PostgresDatabase database,
            Path output,
            String url)
            throws Exception {
        Path load = Files.createDirectory(output.resolve("load"));
        Hybench.runClient(input, load, true, url, null, false, input.timeout(), () -> {});
        Path data = output.resolve("native/Data_" + string(input.nativeConfig(), "sf"));
        Path script = input.source().source().resolve("conf/load_data_pg.sql"),
                manifest = load.resolve("inputs.json");
        HybenchInputs.record(data, script, manifest);
        try (var setup = database.connect("load")) {
            Generation.requireRows(
                    input.baselineRows(), Hybench.load(setup, input.source().source(), data));
        }
        HybenchInputs.requireRuntimeInputs(data, manifest);
        HybenchInputs.dropLoadInputs(data, script);
    }

    /**
     * One HyBench phase window; its source sessions must all close before the next window starts.
     */
    private static Map<String, Object> runHybench(
            Generation.Plan plan,
            Generation.Input input,
            PostgresDatabase database,
            PostgresCapture capture,
            Path batch,
            String phase,
            String url,
            Path stop)
            throws Exception {
        Files.createDirectory(batch);
        var previous = capture.completedSessions();
        Hybench.runClient(input, batch, false, url, stop, false, input.timeout(), capture::check);
        try (var control = database.connect("source-counts")) {
            capture.awaitSources(control);
        }
        var sessions = new java.util.ArrayList<>(capture.completedSessions());
        sessions.removeAll(previous);
        if (sessions.isEmpty())
            throw new java.io.IOException("HyBench window opened no captured PG session: " + batch);
        var source = new LinkedHashMap<String, Long>();
        for (var session : sessions)
            for (var count : object(session, "counts").entrySet())
                source.merge(
                        count.getKey(), ((Number) count.getValue()).longValue(), Math::addExact);
        var client =
                com.google.gson.JsonParser.parseString(
                                Files.readString(batch.resolve("summary.json")))
                        .getAsJsonObject();
        return Map.of(
                "phase",
                phase,
                "client",
                new com.google.gson.Gson().fromJson(client, Map.class),
                "source",
                source,
                "sessions",
                sessions.size());
    }

    static void requireIqCounts(
            java.util.List<Map<String, Object>> batches, Map<String, Long> actual)
            throws java.io.IOException {
        var expected = new LinkedHashMap<String, Long>();
        for (int i = 1; i <= 6; i++) expected.put("IQ-" + i, 0L);
        for (var batch : batches) {
            var client = object(object(batch, "client"), "xp");
            for (int i = 1; i <= 6; i++)
                expected.merge(
                        "IQ-" + i, ((Number) client.get("iq" + i)).longValue(), Math::addExact);
        }
        if (!expected.equals(actual))
            throw new java.io.IOException(
                    "HyBench IQ client/native coverage counts disagree: "
                            + expected
                            + " / "
                            + actual);
    }

    private static double seconds(long start) {
        return (System.nanoTime() - start) / 1e9;
    }
}
