package org.sibench.capture;

import static org.sibench.config.ConfigValues.*;

import com.google.gson.*;
import java.io.IOException;
import java.net.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.sibench.config.*;
import org.sibench.query.TrinoQueries;
import org.sibench.schema.SourceSchema;

/** A fresh Pixels baseline followed by a finite CDC prefix and independently selected queries. */
public final class PixelsExperiment {
    private PixelsExperiment() {}

    public static Map<String, Object> run(
            Path root, Path configuration, Path input, Path baselineDirectory, Path output)
            throws Exception {
        root = root.toRealPath();
        Path cdcDirectory = input == null ? null : root.resolve(input);
        output = root.resolve(output).toAbsolutePath();
        var runtime = SibenchConfig.read(root.resolve(configuration));
        var experiment = PixelsExperimentConfig.settings(runtime);
        var effective = new java.util.LinkedHashMap<>(runtime);
        effective.put("pixels_experiment", experiment);
        var inputs = inputs(root, cdcDirectory, baselineDirectory, experiment);
        var columnar = inputs.baseline();
        var verified = inputs.cdc();
        InputFiles.requireSeparate(
                output.normalize(),
                columnar.directory(),
                verified == null ? null : verified.directory());
        var checked =
                verified == null
                        ? Map.<String, Object>of()
                        : Map.<String, Object>of(
                                "counts",
                                verified.counts(),
                                "manifest_sha256",
                                verified.manifestSha256());
        var source = inputs.source();
        var settings = SibenchConfig.engine(root, runtime, Engine.PIXELS);
        requireQueryPorts(experiment, settings);
        Path build = root.resolve(string(settings, "build_directory")).toRealPath();
        var identity = PixelsBuild.verify(root, build);
        PixelsBaseline.requireStorage(runtime, settings);
        var freshness = object(experiment, "freshness");
        if (bool(freshness, "enabled")
                && source.tables().stream()
                        .noneMatch(
                                t ->
                                        t.name().equals(string(freshness, "table"))
                                                && t.columns().stream()
                                                        .anyMatch(
                                                                c ->
                                                                        c.name()
                                                                                        .equals(
                                                                                                string(
                                                                                                        freshness,
                                                                                                        "column"))
                                                                                && c.type()
                                                                                        .matches(
                                                                                                "timestamp(\\(6\\))? without time zone"))))
            throw new IOException("Freshness requires the named dedicated timestamp(6) column");
        var expected = PixelsBaseline.rows(columnar.manifest());
        boolean tracing = bool(experiment, "trace");
        var timeout = Duration.ofSeconds(positive(experiment, "timeout_seconds"));
        var budget =
                integer(experiment, "workload_requests") == 0
                        ? null
                        : new PixelsRequestBudget(
                                integer(experiment, "workload_requests"),
                                positive(experiment, "max_in_flight_transactions"));
        Path sqlDirectory = root.resolve(string(object(experiment, "queries"), "directory"));
        List<Path> sql = List.of();
        if (bool(object(experiment, "queries"), "enabled")) {
            try (var files = Files.list(sqlDirectory)) {
                sql =
                        files.filter(p -> p.getFileName().toString().endsWith(".sql"))
                                .sorted()
                                .toList();
            }
            if (sql.isEmpty()) throw new IOException("Query directory contains no .sql files");
        }
        var answers =
                bool(object(experiment, "queries"), "enabled")
                        ? answers(sqlDirectory, experiment, columnar)
                        : null;
        // Bind input descriptors before starting target services; CDC content is validated during
        // application.
        Files.createDirectories(output.getParent());
        Files.createDirectory(output);
        OutputFiles.json(output.resolve("effective-config.json"), effective);
        OutputFiles.json(output.resolve("pixels-engine.json"), settings);
        if (verified != null) OutputFiles.json(output.resolve("input.json"), checked);
        OutputFiles.json(
                output.resolve("baseline-input.json"),
                Map.of("manifest_sha256", columnar.sha256(), "manifest", columnar.manifest()));
        OutputFiles.json(output.resolve("engine-build.json"), identity);
        Path runtimeCode = NativeProcess.self();
        var runtimeBuild =
                Map.of(
                        "kind",
                        Files.isRegularFile(runtimeCode) ? "jar" : "classes",
                        "location",
                        runtimeCode.toString(),
                        "sha256",
                        Files.isRegularFile(runtimeCode)
                                ? Digests.sha256(runtimeCode)
                                : PixelsBuild.treeSha256(runtimeCode),
                        "java_version",
                        System.getProperty("java.version"),
                        "java_vendor",
                        System.getProperty("java.vendor"));
        OutputFiles.json(output.resolve("runtime-build.json"), runtimeBuild);
        var timings = new LinkedHashMap<String, Double>();
        long started = System.nanoTime();
        String deployment = string(settings, "pixels_host"), token = UUID.randomUUID().toString();
        var workers = Executors.newFixedThreadPool(2);
        Path runOutput = output;
        try (var host =
                        deployment.equals("local")
                                ? PixelsHost.local(
                                        build,
                                        output.resolve("pixels"),
                                        new Gson().toJsonTree(identity).getAsJsonObject())
                                : PixelsHost.Client.connect(
                                        deployment,
                                        hostToken(),
                                        new Gson().toJsonTree(identity).getAsJsonObject());
                var listener =
                        tracing
                                ? new ServerSocket(0, 1, InetAddress.getByName(host.localAddress()))
                                : null;
                var trace =
                        tracing ? new PixelsTrace(output.resolve("trace"), source, budget) : null;
                var capture = tracing ? new PixelsCapture(trace, listener, token) : null) {
            var request =
                    new LinkedHashMap<String, Object>(
                            Map.of(
                                    "op",
                                    "start",
                                    "run",
                                    deployment.equals("local")
                                            ? "pixels"
                                            : "pixels-" + UUID.randomUUID(),
                                    "overlay",
                                    object(settings, "properties"),
                                    "jvm",
                                    object(settings, "jvm"),
                                    "trace",
                                    tracing));
            request.put("data_storage", string(settings, "data_storage"));
            request.put(
                    "storage",
                    PixelsConfig.storageProperties(runtime, string(settings, "data_storage")));
            request.put(
                    "baseline_max_timestamp",
                    columnar.manifest()
                            .getAsJsonObject("inventory")
                            .get("max_timestamp")
                            .getAsLong());
            if (tracing)
                request.putAll(
                        Map.of(
                                "trace_endpoint",
                                host.localAddress() + ":" + listener.getLocalPort(),
                                "trace_token",
                                token));
            var pixels = host.call(request, timeout);
            OutputFiles.json(
                    output.resolve("pixels-host.json"),
                    Map.of(
                            "deployment",
                            deployment,
                            "address",
                            pixels.get("address").getAsString(),
                            "directory",
                            pixels.get("directory").getAsString(),
                            "data_uri",
                            pixels.get("data_uri").getAsString(),
                            "build",
                            host.identity()));
            PixelsBaseline.deployment(
                    columnar, PixelsBaseline.effectiveStorage(settings, pixels), identity);
            Path pixelsConfig =
                    Files.writeString(
                            output.resolve("pixels.properties"),
                            pixels.get("properties").getAsString());
            if (capture != null) capture.acceptTracer(timeout);
            long loadStarted = System.nanoTime();
            String bound =
                    Files.readString(
                            columnar.directory()
                                    .resolve(
                                            columnar.manifest()
                                                    .getAsJsonObject("schema")
                                                    .get("path")
                                                    .getAsString()));
            var created =
                    host.call(
                            Map.of(
                                    "op",
                                    "create",
                                    "schema",
                                    "postgres",
                                    "table",
                                    "baseline",
                                    "spec",
                                    PixelsBaseline.targetSchema(bound)),
                            timeout);
            Files.writeString(
                    output.resolve("pixels-tables.tsv"),
                    created.get("tables").getAsString(),
                    StandardOpenOption.CREATE_NEW);
            var tables =
                    PixelsSchema.tables(
                            created.get("tables").getAsString(),
                            source,
                            PixelsBaseline.keyTypes(bound),
                            "sibench_marker");
            if (capture != null) capture.call(() -> trace.register(tables), false, timeout);
            var imported =
                    host.call(
                                    Map.of(
                                            "op",
                                            "import-baseline",
                                            "spec",
                                            bound,
                                            "inventory",
                                            columnar.manifest().get("inventory")),
                                    timeout)
                            .getAsJsonObject("baseline");
            var actual = new LinkedHashMap<String, Long>();
            imported.getAsJsonObject("rows")
                    .entrySet()
                    .forEach(e -> actual.put(e.getKey(), e.getValue().getAsLong()));
            Generation.requireRows(expected, actual);
            if (capture != null) capture.synced(() -> trace.finishBaseline(expected), timeout);
            OutputFiles.json(output.resolve("baseline-import.json"), imported);
            timings.put("baseline_import_seconds", seconds(loadStarted));

            var queries = object(experiment, "queries");
            var trino = object(experiment, "trino");
            if (bool(queries, "enabled") || bool(freshness, "enabled")) {
                if (!string(trino, "deployment_directory").isEmpty()) {
                    var launched =
                            host.call(Map.of("op", "start-query", "settings", trino), timeout);
                    trino.put("server", launched.get("server").getAsString());
                    OutputFiles.json(output.resolve("trino.json"), launched);
                } else
                    OutputFiles.json(
                            output.resolve("trino.json"),
                            Map.of(
                                    "ownership",
                                    "external",
                                    "server",
                                    string(trino, "server"),
                                    "user",
                                    string(trino, "user"),
                                    "catalog",
                                    string(trino, "catalog"),
                                    "schema",
                                    string(trino, "schema")));
            }
            var queryFiles = sql;
            Future<?> queryRun = null;
            if (bool(queries, "enabled") && string(queries, "timing").equals("during"))
                queryRun =
                        workers.submit(
                                () -> {
                                    query(queryFiles, queries, trino, runOutput, answers);
                                    return null;
                                });
            CdcInput.Counts selected = new CdcInput.Counts(0, 0, 0, 0);
            long updateStart = System.nanoTime();
            if (budget != null) budget.begin();
            if (bool(experiment, "updates")) {
                try (var sink =
                        PixelsApply.start(
                                build,
                                settings,
                                output.resolve("sink"),
                                pixelsConfig,
                                capture,
                                budget,
                                freshness,
                                trino)) {
                    var update =
                            workers.submit(
                                    () -> {
                                        var counts =
                                                CdcInput.stream(
                                                        verified.directory(),
                                                        verified.manifest(),
                                                        integer(experiment, "max_transactions"),
                                                        sink::admit,
                                                        sink::frame);
                                        sink.finish(counts, timeout);
                                        return counts;
                                    });
                    selected = await(update, queryRun);
                }
            }
            timings.put("apply_and_drain_seconds", seconds(updateStart));
            if (queryRun != null) await(queryRun, null);
            if (bool(queries, "enabled") && string(queries, "timing").equals("after"))
                query(queryFiles, queries, trino, output, answers);
            if (capture != null) {
                capture.synced(trace::finish, timeout);
                capture.close();
            }
            var stopped = host.call(Map.of("op", "stop"), timeout);
            if (budget != null) {
                OutputFiles.json(output.resolve("request-budget.json"), budget.report());
                budget.finish();
            }
            var result = new LinkedHashMap<String, Object>();
            result.putAll(
                    Map.of(
                            "status",
                            "complete",
                            "selected_input",
                            selected,
                            "committed_transactions",
                            selected.transactions(),
                            "committed_changes",
                            selected.changes(),
                            "baseline_manifest_sha256",
                            columnar.sha256(),
                            "trace_enabled",
                            tracing,
                            "pixels_host",
                            pixels.get("address").getAsString(),
                            "stop",
                            stopped));
            if (verified != null) result.put("input_manifest_sha256", verified.manifestSha256());
            if (budget != null) result.put("request_budget", budget.report());
            if (trace != null) {
                var evidence =
                        new LinkedHashMap<String, Object>(
                                Map.of(
                                        "baseline_manifest_sha256",
                                        columnar.sha256(),
                                        "selected_input",
                                        selected,
                                        "engine",
                                        identity,
                                        "runtime",
                                        runtimeBuild,
                                        "effective_config_sha256",
                                        Digests.sha256(output.resolve("effective-config.json"))));
                if (verified != null) evidence.put("cdc_input", checked);
                if (budget != null) evidence.put("request_budget", budget.report());
                result.put(
                        "trace",
                        trace.publish(evidence, integer(experiment, "minimum_workload_requests")));
            }
            host.call(Map.of("op", "delete"), timeout);
            timings.put("total_seconds", seconds(started));
            OutputFiles.json(output.resolve("timings.json"), timings);
            OutputFiles.json(output.resolve("result.json"), result);
            return result;
        } catch (Exception | Error failure) {
            if (budget != null && !Files.exists(output.resolve("request-budget.json"))) {
                try {
                    OutputFiles.json(output.resolve("request-budget.json"), budget.report());
                } catch (Exception diagnostic) {
                    failure.addSuppressed(diagnostic);
                }
            }
            OutputFiles.failure(output, failure);
            throw failure;
        } finally {
            workers.shutdownNow();
            workers.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    record Inputs(PixelsBaseline.Verified baseline, CdcInput.Verified cdc, SourceSchema source) {}

    static void requireQueryPorts(Map<String, Object> experiment, Map<String, Object> settings) {
        if ((bool(object(experiment, "queries"), "enabled")
                        || bool(object(experiment, "freshness"), "enabled"))
                && string(object(experiment, "trino"), "deployment_directory").isEmpty())
            require(
                    object(settings, "properties")
                            .keySet()
                            .containsAll(PixelsConfig.SERVICE_PORTS.keySet()),
                    "External Trino requires fixed Pixels service ports in the engine properties");
    }

    /**
     * Recorded answers apply only to the sealed baseline they were computed from, before any
     * update.
     */
    static HybenchQueries.Rendered answers(
            Path directory, Map<String, Object> experiment, PixelsBaseline.Verified baseline)
            throws IOException {
        var answers = HybenchQueries.open(directory);
        if (answers != null) {
            require(
                    !bool(experiment, "updates"),
                    "Rendered HyBench answers describe the sealed baseline; run them without updates");
            require(
                    answers.manifest()
                            .get("csv_manifest_sha256")
                            .equals(baseline.manifest().get("csv_manifest_sha256")),
                    "Rendered HyBench queries describe another CSV input");
        }
        return answers;
    }

    static Inputs inputs(
            Path root, Path input, Path baselineDirectory, Map<String, Object> experiment)
            throws IOException {
        boolean updates = bool(experiment, "updates");
        require(
                updates == (input != null),
                updates
                        ? "Updates require a CDC input directory"
                        : "Static experiments must omit the CDC input directory");
        var baseline = PixelsBaseline.open(root.resolve(baselineDirectory));
        CdcInput.Verified cdc = null;
        if (updates) {
            // The run restores columnar files and applies CDC frames; it never reads the CDC
            // input's CSV copies.
            cdc = CdcInput.bind(root.resolve(input));
            PixelsBaseline.match(baseline, cdc.manifest());
            require(
                    integer(experiment, "max_transactions") <= cdc.counts().transactions(),
                    "Requested transaction prefix exceeds the published CDC input");
        }
        var source = CsvInput.source(baseline.directory(), baseline.manifest());
        return new Inputs(baseline, cdc, source);
    }

    static void query(
            List<Path> files,
            Map<String, Object> queries,
            Map<String, Object> config,
            Path output,
            HybenchQueries.Rendered answers)
            throws Exception {
        var client =
                new TrinoQueries(
                        URI.create(string(config, "server")),
                        string(config, "user"),
                        string(config, "catalog"),
                        string(config, "schema"),
                        Duration.ofSeconds(positive(config, "timeout_seconds")));
        Path directory = Files.createDirectory(output.resolve("queries"));
        for (long round = 0; round < positive(queries, "rounds"); round++)
            for (int i = 0; i < files.size(); i++) {
                Path file = files.get(i);
                String text = Files.readString(file);
                String digest =
                        java.util.HexFormat.of()
                                .formatHex(
                                        Digests.digest()
                                                .digest(
                                                        text.getBytes(
                                                                java.nio.charset.StandardCharsets
                                                                        .UTF_8)));
                var entry =
                        answers == null
                                ? null
                                : HybenchQueries.entry(answers, file.getFileName().toString());
                // Check the bytes this round read before any of them reaches Trino.
                if (entry != null && !digest.equals(entry.get("sha256").getAsString()))
                    throw new IOException(
                            "Rendered SQL changed after its query set was verified: " + file);
                String sql = text.strip().replaceFirst(";\\s*$", "");
                String name = round + "-" + i;
                var plan = new ArrayList<JsonArray>();
                var explained = client.execute("EXPLAIN " + sql, plan::add);
                OutputFiles.json(
                        directory.resolve(name + "-plan.json"),
                        Map.of("query_id", explained.queryId(), "rows", plan));
                var rows = new ArrayList<JsonArray>();
                var result = client.execute(sql, answers == null ? row -> {} : rows::add);
                var record =
                        new LinkedHashMap<String, Object>(
                                Map.of(
                                        "sql",
                                        sql,
                                        "sql_sha256",
                                        digest,
                                        "source",
                                        file.toString(),
                                        "round",
                                        round,
                                        "result",
                                        result));
                String difference = null;
                if (entry != null) {
                    difference =
                            HybenchQueries.difference(
                                    entry.getAsJsonArray("expected"),
                                    rows,
                                    entry.has("order_column")
                                            ? entry.get("order_column").getAsInt()
                                            : null);
                    record.put("oracle", difference == null ? "matched" : difference);
                }
                OutputFiles.json(directory.resolve(name + "-result.json"), record);
                if (difference != null)
                    throw new IOException(
                            "Trino result differs from the PostgreSQL answer for "
                                    + file.getFileName()
                                    + ": "
                                    + difference);
            }
    }

    /** Wait for finite input completion while propagating companion failures and cancellation. */
    static <T> T await(Future<T> task, Future<?> query) throws Exception {
        try {
            while (true) {
                if (query != null && query.isDone()) query.get();
                try {
                    return task.get(100, TimeUnit.MILLISECONDS);
                } catch (TimeoutException pending) {
                    /* Check the companion query before waiting again. */
                }
            }
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Exception cause) throw cause;
            if (error.getCause() instanceof Error cause) throw cause;
            throw error;
        } finally {
            if (!task.isDone()) task.cancel(true);
        }
    }

    static String hostToken() throws IOException {
        String token = System.getenv("SIBENCH_PIXELS_HOST_TOKEN");
        if (token == null || token.isBlank())
            throw new IOException("Set SIBENCH_PIXELS_HOST_TOKEN for remote Pixels");
        return token;
    }

    private static double seconds(long start) {
        return (System.nanoTime() - start) / 1e9;
    }
}
