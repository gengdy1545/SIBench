package org.sibench.capture;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.sibench.config.BenchmarkSelection;
import org.sibench.config.Digests;
import org.sibench.config.Engine;
import org.sibench.config.SibenchConfig;
import org.sibench.generation.PostgresDatabase;
import org.sibench.schema.SourceSchema;

/** One fresh PostgreSQL source; retains its original baseline and closed CDC files. */
public final class CdcPreparation {
    private static final Duration DRAIN = Duration.ofMinutes(2), CONNECT = Duration.ofMinutes(5);
    private static final String MARKER = "sibench_marker";

    private CdcPreparation() {}

    public static Map<String, Object> run(Path root, Path configuration, Path csvDirectory)
            throws Exception {
        // HyBench COPY reads retained CSVs; publication hashes those inputs and Sysbench's exported
        // CSVs.
        var plan = plan(root, configuration);
        boolean sysbench = plan.inputs().get(0).selection().benchmark().equals("sysbench");
        require(
                sysbench == (csvDirectory == null),
                sysbench
                        ? "Sysbench CDC exports its own baseline; omit CSV_INPUT_DIRECTORY"
                        : "HyBench CDC requires CSV_INPUT_DIRECTORY");
        return generate(
                plan, csvDirectory == null ? null : CsvInput.bind(root.resolve(csvDirectory)));
    }

    public static Map<String, Object> recover(
            Path root, Path configuration, Path working, Path input) throws Exception {
        var plan = plan(root, configuration);
        return generate(
                plan, null, CdcRecovery.verify(plan, root.resolve(working), root.resolve(input)));
    }

    /** CDC needs only the source-side Pixels build; it consumes no target service or storage. */
    static Generation.Plan plan(Path root, Path configuration) throws Exception {
        root = root.toRealPath();
        var runtime = SibenchConfig.read(root.resolve(configuration));
        var selected = Generation.preparationSelection(root, runtime, "hybench", "sysbench");
        var selection =
                new BenchmarkSelection(
                        selected.config(),
                        selected.benchmark(),
                        BenchmarkSelection.Mode.CDC,
                        Engine.PIXELS,
                        selected.name(),
                        selected.workloads(),
                        selected.directory(),
                        selected.generate(),
                        selected.upload());
        var settings = SibenchConfig.cdcSource(root, runtime);
        Path build = NativeBuildCheck.engineDirectory(root, settings, "pixels").toRealPath();
        var plan =
                Generation.inputs(
                        root,
                        runtime,
                        List.of(selection),
                        Map.of(
                                Engine.PIXELS,
                                new Generation.NativeBuild(
                                        build, PixelsBuild.verifySource(root, build), settings)),
                        null);
        requireWorkload(plan.inputs().get(0));
        inputDirectory(plan.inputs().get(0).output(), settings);
        require(
                !object(settings, "source").containsKey("input_directory")
                        || plan.inputs().get(0).selection().benchmark().equals("sysbench"),
                "Separate CDC input_directory currently requires Sysbench");
        return plan;
    }

    /** Working state remains local; a separate fresh input directory may use another filesystem. */
    static Path inputDirectory(Path working, Map<String, Object> settings) throws IOException {
        var source = object(settings, "source");
        if (!source.containsKey("input_directory")) return working;
        Path output = Generation.freshDirectory(Path.of(string(source, "input_directory")));
        InputFiles.requireSeparate(output, working);
        return output;
    }

    static void requireWorkload(Generation.Input input) {
        if (input.selection().benchmark().equals("sysbench")) SysbenchInputs.requireWorkload(input);
        else if (input.selection().singleWorkload().equals("xp"))
            require(
                    integer(input.nativeConfig(), "xp_query_clients") == 0,
                    "Pixels CDC requires HyBench native.xp_query_clients: 0; configure the upstream workload explicitly");
    }

    static Map<String, Object> generate(Generation.Plan plan, CsvInput.Verified csv)
            throws Exception {
        return generate(plan, csv, null);
    }

    private static Map<String, Object> generate(
            Generation.Plan plan, CsvInput.Verified csv, CdcRecovery recovery) throws Exception {
        var input = plan.inputs().get(0);
        requireWorkload(input);
        var build = plan.engines().get(Engine.PIXELS);
        boolean sysbench = input.selection().benchmark().equals("sysbench");
        if (!sysbench) HybenchInputs.requireCompatible(csv, input);
        // The Pixels operation target bounds the captured changes; Sysbench counts its own events.
        long operationTarget = sysbench ? 0 : Generation.pixelsRequestTarget(plan.runtime());
        Path working = input.output(), output = inputDirectory(working, build.settings());
        if (csv != null) InputFiles.requireSeparate(output, csv.directory());
        String workload = input.selection().singleWorkload();
        Path stage = working.resolve(workload);
        var budget =
                SourceChangeBudget.of(
                        input.nativeConfig(),
                        workload,
                        operationTarget,
                        stage.resolve("budget.stop"));
        Files.createDirectories(working.getParent());
        Files.createDirectory(working);
        Files.createDirectories(output.getParent());
        if (!output.equals(working)) Files.createDirectory(output);
        if (csv != null) CsvInput.materialize(csv, output);
        long started = System.nanoTime();
        var timings = new LinkedHashMap<String, Double>();
        var settings =
                new LinkedHashMap<>(
                        org.sibench.config.SibenchConfig.postgresSettings(
                                object(object(build.settings(), "source"), "settings")));
        settings.putAll(
                Map.of(
                        "wal_level",
                        "logical",
                        "max_wal_senders",
                        "4",
                        "max_replication_slots",
                        "4"));
        if (recovery != null) {
            OutputFiles.json(
                    output.resolve("recovery.json"),
                    Map.of(
                            "previous_working",
                            recovery.working().toString(),
                            "previous_input",
                            recovery.input().toString()));
            recovery.relocateDatabase(working.resolve("database"));
        }
        try (var database =
                recovery == null
                        ? PostgresDatabase.create(
                                build.directory().resolve("postgres/runtime"),
                                working.resolve("database"),
                                settings)
                        : PostgresDatabase.reopen(
                                build.directory().resolve("postgres/runtime"),
                                working.resolve("database"),
                                settings)) {
            var cleanup =
                    new Thread(
                            () -> {
                                try {
                                    database.close();
                                } catch (Exception ignored) {
                                    /* Failed preparation retains source diagnostics. */
                                }
                            },
                            "sibench-cdc-source-cleanup");
            Runtime.getRuntime().addShutdownHook(cleanup);
            try {
                OutputFiles.json(
                        output.resolve("effective-config.json"),
                        Generation.effectiveConfig(plan, input));
                OutputFiles.json(output.resolve("engine-build.json"), build.identity());
                OutputFiles.json(output.resolve("client-build.json"), input.buildIdentity());
                String url =
                        "jdbc:postgresql://127.0.0.1:"
                                + database.port()
                                + "/postgres?user=sibench&ApplicationName=sibench:hybench";
                Path spec = output.resolve("pixels-schema.tsv");
                if (sysbench) {
                    if (recovery == null) {
                        long loadStarted = System.nanoTime();
                        PostgresSysbench.cdc(
                                plan, input, database, working.resolve("load"), true, () -> {});
                        timings.put("baseline_load_seconds", seconds(loadStarted));
                    }
                    long exportStarted = System.nanoTime();
                    try (var connection = database.connect("baseline-export")) {
                        if (recovery != null) CdcRecovery.requireBeforeCapture(connection);
                        csv =
                                SysbenchInputs.export(
                                        output.resolve("baseline-input"),
                                        input,
                                        connection,
                                        recovery == null
                                                ? null
                                                : recovery.input()
                                                        .resolve("baseline-input/baseline"));
                    }
                    timings.put("baseline_export_seconds", seconds(exportStarted));
                    // The CDC manifest references these nested CSVs directly. Only small
                    // descriptors
                    // are copied, so remote filesystems need neither hard links nor a second CSV
                    // set.
                    for (String field : List.of("schema", "source_ddl")) {
                        var descriptor = csv.manifest().getAsJsonObject(field);
                        Files.copy(
                                InputFiles.verified(csv.directory(), descriptor),
                                output.resolve(descriptor.get("path").getAsString()));
                    }
                }
                try (var connection = database.connect("load")) {
                    if (!sysbench) {
                        long loadStarted = System.nanoTime();
                        Generation.requireRows(
                                input.baselineRows(),
                                Hybench.load(
                                        connection,
                                        input.source().source(),
                                        output.resolve(
                                                "native/Data_"
                                                        + string(input.nativeConfig(), "sf"))));
                        timings.put("baseline_load_seconds", seconds(loadStarted));
                    }
                    prepareSource(connection, input.source());
                }
                timings.put("baseline_preparation_seconds", seconds(started));
                createSlot(database, input.source());
                try (var capture =
                        CdcCapture.start(
                                build.directory(),
                                build.settings(),
                                working.resolve("sink"),
                                spec,
                                database.port(),
                                output.resolve("cdc"))) {
                    awaitSlot(database, capture.process(), capture::check);
                    Files.createDirectory(stage);
                    long workloadStart = System.nanoTime();
                    if (sysbench)
                        PostgresSysbench.cdc(plan, input, database, stage, false, capture::check);
                    // The client polls the stop file this check writes once CDC has captured the
                    // bound.
                    else
                        Hybench.runClient(
                                input,
                                stage,
                                false,
                                url,
                                budget.enabled() ? budget.stop() : null,
                                budget.enabled(),
                                null,
                                () -> {
                                    capture.check();
                                    budget.observe(capture.counts());
                                });
                    double clientSeconds = seconds(workloadStart);
                    long drainStarted = System.nanoTime();
                    String id = marker(database, capture, 1);
                    var counts = capture.counts();
                    var stageEvidence =
                            new LinkedHashMap<String, Object>(
                                    Map.of(
                                            "marker_transaction",
                                            id,
                                            "seconds",
                                            seconds(workloadStart),
                                            "client_seconds",
                                            clientSeconds,
                                            "drain_seconds",
                                            seconds(drainStarted),
                                            "summary_sha256",
                                            Digests.sha256(stage.resolve("summary.json"))));
                    if (!sysbench) stageEvidence.put("source_budget", budget.accounting(counts));
                    capture.finish();
                    if (sysbench) {
                        long events =
                                positive(
                                        object(
                                                object(input.nativeConfig(), "workloads"),
                                                input.selection().singleWorkload()),
                                        "events");
                        CdcInput.requireSysbenchEvents(
                                capture.counts(), capture.businessTransactions(), events);
                    }
                    database.close();
                    if (!working.equals(output)) CdcInput.awaitClosedFileSizes(output, DRAIN);
                    var evidence = new LinkedHashMap<String, Object>();
                    evidence.put("engine", build.identity());
                    evidence.put("client", input.buildIdentity());
                    evidence.put(
                            "benchmark_source",
                            Map.of(
                                    "commit",
                                    input.source().sourceCommit(),
                                    "files",
                                    input.source().fingerprints()));
                    Path core = NativeProcess.self();
                    evidence.put(
                            "core_sha256",
                            Files.isDirectory(core)
                                    ? PixelsBuild.treeSha256(core)
                                    : Digests.sha256(core));
                    evidence.put("benchmark", input.selection().benchmark());
                    if (sysbench)
                        evidence.put(
                                "completed_source_events",
                                positive(
                                        object(
                                                object(input.nativeConfig(), "workloads"),
                                                input.selection().singleWorkload()),
                                        "events"));
                    evidence.put("workloads", input.selection().workloads());
                    evidence.put(
                            "workload_scope",
                            sysbench
                                    ? "Sysbench oltp_read_write; point/range SELECTs disabled; configured transaction events, no Index Trace request budget"
                                    : "HyBench "
                                            + workload
                                            + "; AP and IQ disabled; "
                                            + (budget.enabled()
                                                    ? "captured business-change budget; final index-operation target checked at Trace export"
                                                    : "configured workload duration"));
                    evidence.put("stages", Map.of(workload, stageEvidence));
                    evidence.put(
                            "effective_config_sha256",
                            Digests.sha256(output.resolve("effective-config.json")));
                    if (!sysbench)
                        evidence.put(
                                "parameters_sha256",
                                Digests.sha256(
                                        output.resolve("native/parameters/parameters.toml")));
                    var baseline = csv;
                    var manifest =
                            Generation.publishThenDiscard(
                                    () ->
                                            CdcInput.publish(
                                                    output, baseline, capture.counts(), evidence),
                                    database.data(),
                                    timings);
                    timings.put("total_seconds", seconds(started));
                    OutputFiles.json(
                            output.resolve("result.json"),
                            Map.of(
                                    "status",
                                    "complete",
                                    "input",
                                    output.toString(),
                                    "timings",
                                    timings));
                    return manifest;
                }
            } finally {
                try {
                    Runtime.getRuntime().removeShutdownHook(cleanup);
                } catch (IllegalStateException stopping) {
                    /* The shutdown hook owns source cleanup. */
                }
            }
        } catch (Exception | Error failure) {
            OutputFiles.failure(output, failure);
            throw failure;
        }
    }

    static String marker(PostgresDatabase database, CdcCapture capture, int number)
            throws Exception {
        try (var connection = database.connect("marker")) {
            connection.setAutoCommit(false);
            String id;
            try (var statement = connection.createStatement();
                    var result = statement.executeQuery("SELECT txid_current()::text")) {
                if (!result.next()) throw new IOException("Missing source marker transaction ID");
                id = result.getString(1);
            }
            capture.expectMarker(id);
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("INSERT INTO " + MARKER + " VALUES(" + number + ")");
            }
            connection.commit();
            capture.awaitMarker(id, DRAIN);
            return id;
        }
    }

    static void createSlot(PostgresDatabase database, SourceSchema source) throws Exception {
        try (var setup = database.connect("replication")) {
            var names = new ArrayList<String>();
            for (var table : source.tables()) names.add(PostgresDatabase.identifier(table.name()));
            names.add(MARKER);
            execute(
                    setup,
                    "CREATE PUBLICATION "
                            + PixelsSink.SLOT
                            + " FOR TABLE "
                            + String.join(",", names));
            execute(
                    setup,
                    "SELECT pg_create_logical_replication_slot('"
                            + PixelsSink.SLOT
                            + "','pgoutput')");
        }
    }

    /**
     * Before images for UPDATE/DELETE, a marker table for phase barriers and no primary-key
     * changes.
     */
    static void prepareSource(Connection database, SourceSchema source) throws Exception {
        execute(database, "CREATE TABLE " + MARKER + "(id bigint PRIMARY KEY)");
        execute(
                database,
                """
                CREATE FUNCTION public.sibench_reject_key_change() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  RAISE EXCEPTION 'primary key assignment is unsupported';
                END $$""");
        for (var table : source.tables()) {
            String key =
                    table.indexes().stream()
                            .filter(SourceSchema.Index::primary)
                            .findFirst()
                            .orElseThrow()
                            .column();
            execute(
                    database,
                    "ALTER TABLE "
                            + PostgresDatabase.identifier(table.name())
                            + " REPLICA IDENTITY FULL");
            // AFTER sees the final row of every BEFORE trigger, whatever their name order.
            execute(
                    database,
                    "CREATE TRIGGER sibench_reject_key_change AFTER UPDATE ON "
                            + PostgresDatabase.identifier(table.name())
                            + " FOR EACH ROW WHEN (OLD."
                            + PostgresDatabase.identifier(key)
                            + " IS DISTINCT FROM NEW."
                            + PostgresDatabase.identifier(key)
                            + ") EXECUTE FUNCTION public.sibench_reject_key_change()");
        }
        execute(database, "ALTER TABLE " + MARKER + " REPLICA IDENTITY FULL");
    }

    /**
     * Debezium streams from the pre-created slot once it is active; the workload starts only then.
     */
    static void awaitSlot(PostgresDatabase database, Process sink, NativeProcess.Check check)
            throws Exception {
        long deadline = System.nanoTime() + CONNECT.toNanos();
        try (var control = database.connect("slot")) {
            while (true) {
                check.run();
                if (!sink.isAlive())
                    throw new IOException("pixels-sink exited with " + sink.exitValue());
                try (var query = control.createStatement();
                        var rows =
                                query.executeQuery(
                                        "SELECT active FROM pg_replication_slots WHERE slot_name = '"
                                                + PixelsSink.SLOT
                                                + "'")) {
                    if (rows.next() && rows.getBoolean(1)) return;
                }
                if (System.nanoTime() > deadline)
                    throw new IOException("pixels-sink did not start streaming");
                Thread.sleep(200);
            }
        }
    }

    private static void execute(Connection database, String sql) throws Exception {
        try (var statement = database.createStatement()) {
            statement.execute(sql);
        }
    }

    private static double seconds(long started) {
        return (System.nanoTime() - started) / 1e9;
    }
}
