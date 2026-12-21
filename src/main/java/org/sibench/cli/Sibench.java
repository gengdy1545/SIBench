package org.sibench.cli;

import com.google.gson.GsonBuilder;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.sibench.adapters.IndexServer;
import org.sibench.adapters.ReliveReader;
import org.sibench.adapters.ServiceConfig;
import org.sibench.analysis.TraceAccesses;
import org.sibench.analysis.TraceKeyCounts;
import org.sibench.analysis.UpdateLocality;
import org.sibench.capture.CdcInput;
import org.sibench.capture.CdcPreparation;
import org.sibench.capture.CsvInput;
import org.sibench.capture.Generation;
import org.sibench.capture.HybenchInputs;
import org.sibench.capture.HybenchQueries;
import org.sibench.capture.InputStore;
import org.sibench.capture.PixelsBaseline;
import org.sibench.capture.PixelsExperiment;
import org.sibench.capture.PixelsHost;
import org.sibench.config.BenchmarkSelection;
import org.sibench.config.ConfigValues;
import org.sibench.config.ObjectStore;
import org.sibench.config.SibenchConfig;
import org.sibench.replay.ReliveTrial;
import org.sibench.replay.ReplayConfig;
import org.sibench.replay.ReplayInput;
import org.sibench.replay.ServiceReplay;
import org.sibench.replay.ServiceTarget;
import org.sibench.timing.RunTiming;
import org.sibench.workloads.ScaleInspector;

/** Command-line entry point: one subcommand per run, its result printed as JSON. */
public final class Sibench {
    private Sibench() {}

    /** A command's result: JSON for objects, verbatim for text, nothing for null. */
    @FunctionalInterface
    private interface Action {
        Object run(Path root, List<String> arguments, PrintStream out, PrintStream err)
                throws Exception;
    }

    /**
     * One subcommand. {@code arguments} is its usage and also its arity: {@code [X]} is optional
     * and {@code [X ...]} repeats.
     */
    private record Command(String name, String arguments, String summary, Action action) {
        int minimum() {
            return (int) words().stream().filter(word -> !word.startsWith("[")).count();
        }

        int maximum() {
            return arguments.contains("...]") ? Integer.MAX_VALUE : words().size();
        }

        private List<String> words() {
            return arguments.isEmpty()
                    ? List.of()
                    : List.of(arguments.replace(" ...]", "...]").split(" "));
        }
    }

    private static final List<Command> COMMANDS =
            List.of(
                    new Command(
                            "inspect-scale",
                            "[PROFILE ...]",
                            "Validate benchmark profiles and report expected rows, without generating data",
                            Sibench::inspectScale),
                    new Command(
                            "trace-paths",
                            "CONFIG",
                            "Print the Trace directory of every benchmark entry",
                            (root, a, out, err) -> {
                                var paths = new LinkedHashMap<String, String>();
                                BenchmarkSelection.directories(
                                                root, SibenchConfig.read(root.resolve(a.get(0))))
                                        .forEach((name, path) -> paths.put(name, path.toString()));
                                return paths;
                            }),
                    new Command(
                            "generate",
                            "CONFIG",
                            "Capture the selected benchmarks into Traces",
                            (root, a, out, err) -> Generation.run(root, Path.of(a.get(0)))),
                    new Command(
                            "prepare-csv",
                            "CONFIG OUTPUT_DIRECTORY",
                            "Generate and seal the HyBench CSV baseline",
                            (root, a, out, err) ->
                                    HybenchInputs.prepare(
                                            root, Path.of(a.get(0)), Path.of(a.get(1)))),
                    new Command(
                            "check-csv-input",
                            "INPUT_DIRECTORY",
                            "Verify a sealed CSV input",
                            (root, a, out, err) -> CsvInput.check(root.resolve(a.get(0)))),
                    new Command(
                            "prepare-cdc",
                            "CONFIG [CSV_INPUT_DIRECTORY]",
                            "Run the source workload on PostgreSQL and seal its CDC input (HyBench"
                                    + " takes the CSV input; Sysbench exports its own)",
                            (root, a, out, err) ->
                                    CdcPreparation.run(
                                            root,
                                            Path.of(a.get(0)),
                                            a.size() == 2 ? Path.of(a.get(1)) : null)),
                    new Command(
                            "recover-cdc",
                            "CONFIG PREVIOUS_WORKING_DIRECTORY PREVIOUS_INPUT_DIRECTORY",
                            "Resume Sysbench CDC preparation interrupted before CDC setup",
                            (root, a, out, err) ->
                                    CdcPreparation.recover(
                                            root,
                                            Path.of(a.get(0)),
                                            Path.of(a.get(1)),
                                            Path.of(a.get(2)))),
                    new Command(
                            "check-cdc-input",
                            "INPUT_DIRECTORY [SYSBENCH_SOURCE_EVENTS]",
                            "Verify a sealed CDC input",
                            (root, a, out, err) ->
                                    CdcInput.check(
                                            root.resolve(a.get(0)),
                                            a.size() == 2 ? Long.valueOf(a.get(1)) : null)),
                    new Command(
                            "publish-input",
                            "CONFIG OBJECT_URI INPUT_DIRECTORY",
                            "Upload a sealed input to object storage",
                            (root, a, out, err) -> transfer(root, a, true)),
                    new Command(
                            "fetch-input",
                            "CONFIG OBJECT_URI OUTPUT_DIRECTORY",
                            "Download and verify a published input",
                            (root, a, out, err) -> transfer(root, a, false)),
                    new Command(
                            "prepare-pixels-baseline",
                            "CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY",
                            "Load a CSV input into Pixels and seal the columnar baseline",
                            (root, a, out, err) ->
                                    PixelsBaseline.prepare(
                                            root,
                                            Path.of(a.get(0)),
                                            Path.of(a.get(1)),
                                            Path.of(a.get(2)))),
                    new Command(
                            "prepare-pixels-inputs",
                            "CONFIG CSV_INPUT_DIRECTORY PIXELS_BASELINE_DIRECTORY",
                            "Prepare the HyBench CDC input and Pixels baseline from one CSV input",
                            (root, a, out, err) ->
                                    PixelsBaseline.prepareInputs(
                                            root,
                                            Path.of(a.get(0)),
                                            Path.of(a.get(1)),
                                            Path.of(a.get(2)))),
                    new Command(
                            "check-pixels-baseline",
                            "INPUT_DIRECTORY",
                            "Verify a Pixels baseline manifest and its local descriptors",
                            (root, a, out, err) -> PixelsBaseline.check(root.resolve(a.get(0)))),
                    new Command(
                            "render-queries",
                            "CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY SEED INSTANCES",
                            "Render HyBench IQ/AP statements with literal parameters",
                            (root, a, out, err) ->
                                    HybenchQueries.prepare(
                                            root,
                                            Path.of(a.get(0)),
                                            Path.of(a.get(1)),
                                            Path.of(a.get(2)),
                                            Long.parseLong(a.get(3)),
                                            Integer.parseInt(a.get(4)))),
                    new Command(
                            "pixels-experiment",
                            "CONFIG [CDC_INPUT_DIRECTORY] PIXELS_BASELINE_DIRECTORY OUTPUT_DIRECTORY",
                            "Run a Pixels experiment over a sealed baseline and optional CDC input",
                            (root, a, out, err) ->
                                    PixelsExperiment.run(
                                            root,
                                            Path.of(a.get(0)),
                                            a.size() == 4 ? Path.of(a.get(1)) : null,
                                            Path.of(a.get(a.size() - 2)),
                                            Path.of(a.get(a.size() - 1)))),
                    new Command(
                            "pixels-host",
                            "ADDRESS:PORT BUILD WORK_ROOT TOKEN_FILE",
                            "Serve the Pixels side of preparation and experiments for a remote controller",
                            (root, a, out, err) -> {
                                PixelsHost.serve(
                                        a.get(0),
                                        Path.of(a.get(1)).toAbsolutePath(),
                                        Path.of(a.get(2)).toAbsolutePath(),
                                        Path.of(a.get(3)));
                                return null;
                            }),
                    new Command(
                            "index-server",
                            "CONFIG SERVICE_CONFIG [RELIVE_TRIAL]",
                            "Serve a RocksDB-Cloud, SlateDB or embedded Relive index over gRPC",
                            Sibench::indexServer),
                    new Command(
                            "relive-reader",
                            "CLIENT_CONFIG RELIVE_TRIAL",
                            "Serve first reads on the independent Relive host via loopback",
                            (root, a, out, err) -> {
                                var trial = ReliveTrial.read(root.resolve(a.get(1)));
                                ReliveReader.serve(
                                        root.resolve(a.get(0)),
                                        trial.phase().attempt(),
                                        trial.port(),
                                        trial.lanes());
                                return null;
                            }),
                    new Command(
                            "replay-relive",
                            "REPLAY_CONFIG BENCHMARK REPORT RELIVE_TRIAL",
                            "Run a diagnostic replay with a writer transition and independent first reads",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                return ReliveTrial.read(root.resolve(a.get(3)))
                                        .replay(
                                                BenchmarkSelection.directory(
                                                        root, document, a.get(1)),
                                                ReplayConfig.from(document),
                                                ServiceTarget.of(document),
                                                root.resolve(a.get(2)))
                                        .get("result");
                            }),
                    new Command(
                            "check-replay",
                            "REPLAY_CONFIG BENCHMARK",
                            "Verify a Trace and its operation supply without contacting a service",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                return ReplayInput.check(
                                        BenchmarkSelection.directory(root, document, a.get(1)),
                                        ReplayConfig.from(document));
                            }),
                    new Command(
                            "replay-service",
                            "REPLAY_CONFIG BENCHMARK REPORT [OBSERVATION_ID]",
                            "Replay a Trace against the gRPC index service in target.service",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                return ServiceReplay.run(
                                                BenchmarkSelection.directory(
                                                        root, document, a.get(1)),
                                                ReplayConfig.from(document),
                                                ServiceTarget.of(document),
                                                root.resolve(a.get(2)),
                                                a.size() == 4
                                                        ? java.util.Optional.of(
                                                                java.util.UUID.fromString(a.get(3)))
                                                        : java.util.Optional.empty())
                                        .get("result");
                            }),
                    new Command(
                            "verify-service",
                            "REPLAY_CONFIG BENCHMARK REPORT",
                            "Check snapshot searches against a service that already holds the Trace",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                return ServiceReplay.verify(
                                                BenchmarkSelection.directory(
                                                        root, document, a.get(1)),
                                                ReplayConfig.from(document),
                                                ServiceTarget.of(document),
                                                root.resolve(a.get(2)))
                                        .get("result");
                            }),
                    new Command(
                            "analyze-locality",
                            "CONFIG BENCHMARK OUTPUT_DIRECTORY",
                            "Estimate static baseline layout, update windows and their overlap",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                UpdateLocality.run(
                                        BenchmarkSelection.directory(root, document, a.get(1)),
                                        UpdateLocality.Config.from(document),
                                        root.resolve(a.get(2)));
                                return Files.readString(
                                        root.resolve(a.get(2)).resolve("summary.json"));
                            }),
                    new Command(
                            "analyze-accesses",
                            "CONFIG BENCHMARK OUTPUT",
                            "Measure returned-row locality in Trace request order",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                var accesses = accesses(document);
                                TraceAccesses.run(
                                        BenchmarkSelection.directory(root, document, a.get(1)),
                                        root.resolve(a.get(2)),
                                        ConfigValues.positive(accesses, "window_requests"),
                                        ConfigValues.positive(accesses, "sort_memory_bytes"));
                                return Files.readString(
                                        root.resolve(a.get(2)).resolve("summary.json"));
                            }),
                    new Command(
                            "count-access-keys",
                            "CONFIG [BENCHMARK ...]",
                            "Count the keys that baseline and workload Puts write",
                            (root, a, out, err) -> {
                                var document = SibenchConfig.read(root.resolve(a.get(0)));
                                var directories =
                                        new LinkedHashMap<>(
                                                BenchmarkSelection.directories(root, document));
                                if (a.size() > 1) {
                                    var selected = a.subList(1, a.size());
                                    if (!directories.keySet().containsAll(selected))
                                        throw new IllegalArgumentException(
                                                "Unknown benchmark selection: " + selected);
                                    directories.keySet().retainAll(selected);
                                }
                                return TraceKeyCounts.run(
                                        directories,
                                        ConfigValues.positive(
                                                accesses(document), "sort_memory_bytes"));
                            }));

    public static void main(String[] args) {
        // Close before exiting: System.exit() never returns, so a finally block would not run.
        int status = run(args, System.out, System.err);
        RunTiming.current().close();
        System.exit(status);
    }

    public static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length == 0 || args[0].equals("--help") || args[0].equals("-h")) {
            printHelp(out);
            return 0;
        }
        try {
            Command command =
                    COMMANDS.stream()
                            .filter(c -> c.name().equals(args[0]))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalArgumentException(
                                                    "Unknown command: " + args[0]));
            Path root = Path.of("").toAbsolutePath();
            List<String> arguments = new ArrayList<>();
            for (int i = 1; i < args.length; i++) {
                if (args[i].equals("--help") || args[i].equals("-h")) {
                    printHelp(out);
                    return 0;
                } else if (args[i].equals("--root") || args[i].equals("--timing")) {
                    if (++i == args.length)
                        throw new IllegalArgumentException(args[i - 1] + " requires a path");
                    Path path = Path.of(args[i]).toAbsolutePath();
                    if (args[i - 1].equals("--root")) root = path;
                    else RunTiming.open(path).phase(command.name());
                } else if (args[i].startsWith("-")) {
                    throw new IllegalArgumentException("Unknown option: " + args[i]);
                } else {
                    arguments.add(args[i]);
                }
            }
            if (arguments.size() < command.minimum() || arguments.size() > command.maximum())
                throw new IllegalArgumentException(
                        command.name() + " requires " + command.arguments());
            Object result = command.action().run(root.toRealPath(), arguments, out, err);
            if (result instanceof String text) out.println(text);
            else if (result != null)
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result));
            return 0;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            err.println("SIBench interrupted");
            return 1;
        } catch (Exception error) {
            err.println("SIBench failed: " + error.getMessage());
            if (System.getProperty("sibench.trace") != null) error.printStackTrace(err);
            return 1;
        }
    }

    private static Object inspectScale(
            Path root, List<String> profiles, PrintStream out, PrintStream err) throws Exception {
        List<Map<String, Object>> reports = new ArrayList<>();
        for (String profile : profiles.isEmpty() ? ScaleInspector.DEFAULT_PROFILES : profiles)
            reports.add(ScaleInspector.inspect(root, Path.of(profile)));
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("status", "profiles_valid");
        report.put("workspace_free_bytes", Files.getFileStore(root).getUsableSpace());
        report.put("profiles", reports);
        // Profiles may contain nulls and HTML-like text; print them as they are.
        out.println(
                new GsonBuilder()
                        .serializeNulls()
                        .setPrettyPrinting()
                        .disableHtmlEscaping()
                        .create()
                        .toJson(report));
        return null;
    }

    private static Object transfer(Path root, List<String> a, boolean publish) throws Exception {
        try (var store = new InputStore(ObjectStore.of(root.resolve(a.get(0)), a.get(1)))) {
            return publish
                    ? store.publish(root.resolve(a.get(2)))
                    : store.fetch(root.resolve(a.get(2)));
        }
    }

    private static Map<String, Object> accesses(Map<String, Object> document) {
        return ConfigValues.object(ConfigValues.object(document, "analysis"), "accesses");
    }

    private static Object indexServer(Path root, List<String> a, PrintStream out, PrintStream err)
            throws Exception {
        var service =
                ServiceConfig.ofServer(
                        root, Path.of(a.get(1)), SibenchConfig.read(root.resolve(a.get(0))));
        var trial = a.size() == 3 ? ReliveTrial.read(root.resolve(a.get(2))) : null;
        var backend = trial == null ? service.backend() : trial.open(service);
        IndexServer server;
        try {
            server =
                    IndexServer.start(
                            service.port(),
                            backend,
                            service.execution(),
                            trial == null ? null : trial.phase());
        } catch (Exception failure) {
            try {
                backend.close();
            } catch (Exception close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
        Throwable failed = null;
        var closing = new AtomicBoolean();
        var shutdown =
                new Thread(
                        () -> {
                            if (!closing.compareAndSet(false, true)) return;
                            try {
                                server.closeWithBackend();
                            } catch (Exception error) {
                                err.println("Index service shutdown failed: " + error);
                            }
                        },
                        "sibench-index-shutdown");
        Runtime.getRuntime().addShutdownHook(shutdown);
        try {
            out.println("index-server " + backend.describe().name() + " on port " + server.port());
            out.flush();
            server.awaitTermination();
        } catch (Exception | Error error) {
            failed = error;
            throw error;
        } finally {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdown);
            } catch (IllegalStateException shuttingDown) {
                /* The shutdown hook owns cleanup. */
            }
            // A failed shutdown leaves native calls alive; keep their handles valid.
            try {
                if (closing.compareAndSet(false, true)) server.closeWithBackend();
            } catch (Exception close) {
                if (failed == null) throw close;
                failed.addSuppressed(close);
            }
        }
        return null;
    }

    private static void printHelp(PrintStream out) {
        out.println("Usage: java -jar build/sibench/sibench.jar COMMAND [OPTIONS] ARGUMENTS");
        out.println();
        out.println("Commands:");
        for (Command command : COMMANDS) {
            out.println(
                    "  "
                            + command.name()
                            + (command.arguments().isEmpty() ? "" : " " + command.arguments()));
            out.println("      " + command.summary());
        }
        out.println();
        out.println("Options:");
        out.println(
                "  --root PATH    Project root that command paths resolve against (default: working"
                        + " directory); --timing and pixels-host paths use the working directory");
        out.println(
                "  --timing FILE  Append the command's phases to FILE and record its process and"
                        + " directory samples there");
        out.println("  -h, --help     Show this help");
    }
}
