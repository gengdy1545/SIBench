package org.sibench.cli;

import org.sibench.replay.ReplayInput;
import org.sibench.config.BenchmarkSelection;
import org.sibench.config.ConfigValues;
import org.sibench.config.SibenchConfig;
import com.google.gson.GsonBuilder;

import org.sibench.capture.RunTiming;
import org.sibench.adapters.IndexServer;
import org.sibench.adapters.ServiceConfig;
import org.sibench.adapters.ServiceReplay;
import org.sibench.replay.ReplayConfig;
import org.sibench.workloads.ScaleInspector;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class Sibench {
    private Sibench() {}

    private static void printServiceHelp(PrintStream out) {
        out.println("       java -jar build/sibench/sibench.jar generate [--root PATH] CONFIG");
        out.println("       java -jar build/sibench/sibench.jar trace-paths CONFIG");
        out.println("       java -jar build/sibench/sibench.jar prepare-pixels-baseline CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar prepare-pixels-inputs CONFIG CSV_INPUT_DIRECTORY PIXELS_BASELINE_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar check-pixels-baseline INPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar prepare-csv [--root PATH] CONFIG OUTPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar check-csv-input INPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar publish-input CONFIG OBJECT_URI INPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar fetch-input CONFIG OBJECT_URI MANIFEST_SHA256 OUTPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar prepare-cdc [--root PATH] CONFIG [CSV_INPUT_DIRECTORY]");
        out.println("       java -jar build/sibench/sibench.jar recover-cdc CONFIG PREVIOUS_WORKING_DIRECTORY PREVIOUS_INPUT_DIRECTORY");
        out.println("       java -jar build/sibench/sibench.jar check-cdc-input INPUT_DIRECTORY [SYSBENCH_SOURCE_EVENTS]");
        out.println("       java -jar build/sibench/sibench.jar render-queries CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY SEED INSTANCES");
        out.println("       java -jar build/sibench/sibench.jar pixels-experiment CONFIG [CDC_INPUT_DIRECTORY] PIXELS_BASELINE_DIRECTORY OUTPUT_DIRECTORY");
        out.println(
                "       java -jar build/sibench/sibench.jar pixels-host ADDRESS:PORT BUILD WORK_ROOT TOKEN_FILE"
                        + "   (Pixels side of baseline preparation and experiments for a remote pixels_host)");
        out.println(
                "       java -jar build/sibench/sibench.jar index-server CONFIG SERVICE_CONFIG"
                        + "   (serves RocksDB-Cloud / SlateDB / embedded Relive)");
        out.println(
                "       java -jar build/sibench/sibench.jar replay-service REPLAY_CONFIG"
                        + " BENCHMARK REPORT"
                        + "   (target.service: common gRPC endpoint)");
        out.println(
                "       java -jar build/sibench/sibench.jar verify-service REPLAY_CONFIG"
                        + " BENCHMARK REPORT"
                        + "   (snapshot searches against an index already holding the trace)");
        out.println(
                "       java -jar build/sibench/sibench.jar analyze-locality CONFIG BENCHMARK OUTPUT"
                        + "   (static baseline layout, update windows and overlap estimate)");
        out.println("       java -jar build/sibench/sibench.jar analyze-accesses CONFIG BENCHMARK OUTPUT");
        out.println("       java -jar build/sibench/sibench.jar count-access-keys CONFIG [BENCHMARK ...]");
    }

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
            if (!List.of(
                            "inspect-scale",
                            "trace-paths",
                            "generate",
                            "prepare-pixels-baseline",
                            "prepare-pixels-inputs",
                            "check-pixels-baseline",
                            "prepare-csv",
                            "check-csv-input",
                            "publish-input",
                            "fetch-input",
                            "prepare-cdc",
                            "recover-cdc",
                            "check-cdc-input",
                            "render-queries",
                            "pixels-experiment",
                            "pixels-host",
                            "check-replay",
                            "index-server",
                            "replay-service",
                            "verify-service",
                            "analyze-locality",
                            "analyze-accesses",
                            "count-access-keys")
                    .contains(args[0])) {
                throw new IllegalArgumentException("Unknown command: " + args[0]);
            }
            Path root = Path.of("").toAbsolutePath();
            List<String> profiles = new ArrayList<>();
            for (int i = 1; i < args.length; i++) {
                if (args[i].equals("--help") || args[i].equals("-h")) {
                    printHelp(out);
                    return 0;
                } else if (args[i].equals("--root")) {
                    if (++i == args.length) {
                        throw new IllegalArgumentException("--root requires a path");
                    }
                    root = Path.of(args[i]).toAbsolutePath();
                } else if (args[i].equals("--timing")) {
                    if (++i == args.length)
                        throw new IllegalArgumentException("--timing requires a path");
                    RunTiming.open(Path.of(args[i]).toAbsolutePath()).phase(args[0]);
                } else if (args[i].startsWith("-")) {
                    throw new IllegalArgumentException("Unknown option: " + args[i]);
                } else {
                    profiles.add(args[i]);
                }
            }
            if (args[0].equals("pixels-experiment")) {
                if (profiles.size() != 3 && profiles.size() != 4) throw new IllegalArgumentException("pixels-experiment requires CONFIG [CDC_INPUT_DIRECTORY] PIXELS_BASELINE_DIRECTORY OUTPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(org.sibench.capture.PixelsExperiment.run(root,
                        Path.of(profiles.get(0)), profiles.size() == 4 ? Path.of(profiles.get(1)) : null,
                        Path.of(profiles.get(profiles.size() - 2)), Path.of(profiles.get(profiles.size() - 1)))));
                return 0;
            }
            if (args[0].equals("render-queries")) {
                if (profiles.size() != 5) throw new IllegalArgumentException("render-queries requires CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY SEED INSTANCES");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(org.sibench.capture.HybenchQueries.prepare(root,
                        Path.of(profiles.get(0)), Path.of(profiles.get(1)), Path.of(profiles.get(2)),
                        Long.parseLong(profiles.get(3)), Integer.parseInt(profiles.get(4)))));
                return 0;
            }
            if (args[0].equals("publish-input") || args[0].equals("fetch-input")) {
                boolean publish = args[0].equals("publish-input");
                if (profiles.size() != (publish ? 3 : 4)) throw new IllegalArgumentException(
                        publish ? "publish-input requires CONFIG OBJECT_URI INPUT_DIRECTORY"
                                : "fetch-input requires CONFIG OBJECT_URI MANIFEST_SHA256 OUTPUT_DIRECTORY");
                var settings = org.sibench.config.ObjectStore.of(root.resolve(profiles.get(0)), profiles.get(1));
                try (var store = new org.sibench.capture.InputStore(settings)) {
                    var result = publish ? store.publish(root.resolve(profiles.get(2)))
                            : store.fetch(profiles.get(2), root.resolve(profiles.get(3)));
                    out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result));
                }
                return 0;
            }
            if (args[0].equals("prepare-pixels-baseline")) {
                if (profiles.size() != 3) throw new IllegalArgumentException("prepare-pixels-baseline requires CONFIG CSV_INPUT_DIRECTORY OUTPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(org.sibench.capture.PixelsBaseline.prepare(root,
                        Path.of(profiles.get(0)), Path.of(profiles.get(1)), Path.of(profiles.get(2)))));
                return 0;
            }
            if (args[0].equals("prepare-pixels-inputs")) {
                if (profiles.size() != 3) throw new IllegalArgumentException("prepare-pixels-inputs requires CONFIG CSV_INPUT_DIRECTORY PIXELS_BASELINE_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(org.sibench.capture.PixelsBaseline.prepareInputs(root,
                        Path.of(profiles.get(0)), Path.of(profiles.get(1)), Path.of(profiles.get(2)))));
                return 0;
            }
            if (args[0].equals("check-pixels-baseline")) {
                if (profiles.size() != 1) throw new IllegalArgumentException("check-pixels-baseline requires INPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(org.sibench.capture.PixelsBaseline.check(root.resolve(profiles.get(0)))));
                return 0;
            }
            if (args[0].equals("prepare-csv")) {
                if (profiles.size() != 2) throw new IllegalArgumentException("prepare-csv requires CONFIG OUTPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.HybenchInputs.prepare(root, Path.of(profiles.get(0)), Path.of(profiles.get(1)))));
                return 0;
            }
            if (args[0].equals("check-csv-input")) {
                if (profiles.size() != 1) throw new IllegalArgumentException("check-csv-input requires INPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.CsvInput.check(root.resolve(profiles.get(0)))));
                return 0;
            }
            if (args[0].equals("recover-cdc")) {
                if (profiles.size() != 3) throw new IllegalArgumentException("recover-cdc requires CONFIG PREVIOUS_WORKING_DIRECTORY PREVIOUS_INPUT_DIRECTORY");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.CdcPreparation.recover(root, Path.of(profiles.get(0)), Path.of(profiles.get(1)), Path.of(profiles.get(2)))));
                return 0;
            }
            if (args[0].equals("prepare-cdc")) {
                if (profiles.size() < 1 || profiles.size() > 2) throw new IllegalArgumentException("prepare-cdc requires CONFIG [CSV_INPUT_DIRECTORY]");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.CdcPreparation.run(root, Path.of(profiles.get(0)), profiles.size() == 2 ? Path.of(profiles.get(1)) : null)));
                return 0;
            }
            if (args[0].equals("check-cdc-input")) {
                if (profiles.size() < 1 || profiles.size() > 2)
                    throw new IllegalArgumentException("check-cdc-input requires INPUT_DIRECTORY [SYSBENCH_SOURCE_EVENTS]");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.CdcInput.check(root.resolve(profiles.get(0)),
                                profiles.size() == 2 ? Long.valueOf(profiles.get(1)) : null)));
                return 0;
            }
            if (args[0].equals("trace-paths")) {
                if (profiles.size() != 1) throw new IllegalArgumentException("trace-paths requires CONFIG");
                var paths = new LinkedHashMap<String, String>();
                BenchmarkSelection.directories(root, SibenchConfig.read(root.resolve(profiles.get(0))))
                        .forEach((name, path) -> paths.put(name, path.toString()));
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(paths));
                return 0;
            }
            if (args[0].equals("generate")) {
                if (profiles.size() != 1) throw new IllegalArgumentException("generate requires one runtime CONFIG");
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(
                        org.sibench.capture.Generation.run(root,Path.of(profiles.get(0)))));
                return 0;
            }
            if (args[0].equals("pixels-host")) {
                if (profiles.size() != 4)
                    throw new IllegalArgumentException("pixels-host requires ADDRESS:PORT BUILD WORK_ROOT TOKEN_FILE");
                org.sibench.capture.PixelsHost.serve(profiles.get(0), Path.of(profiles.get(1)).toAbsolutePath(),
                        Path.of(profiles.get(2)).toAbsolutePath(), Path.of(profiles.get(3)));
                return 0;
            }
            root = root.toRealPath();
            if (args[0].equals("index-server")) {
                if (profiles.size() != 2)
                    throw new IllegalArgumentException("index-server requires CONFIG SERVICE_CONFIG");
                var service = ServiceConfig.ofServer(root, Path.of(profiles.get(1)), SibenchConfig.read(root.resolve(profiles.get(0))));
                RunTiming.current().measure(service.path());
                var backend = service.backend();
                IndexServer server;
                try { server = IndexServer.start(service.port(), backend, service.execution()); }
                catch (Exception failure) {
                    try { backend.close(); } catch (Exception close) { failure.addSuppressed(close); }
                    throw failure;
                }
                Throwable failed = null;
                var closing = new java.util.concurrent.atomic.AtomicBoolean();
                var shutdown = new Thread(() -> {
                    if (!closing.compareAndSet(false, true)) return;
                    try { server.closeWithBackend(); }
                    catch (Exception error) { err.println("Index service shutdown failed: " + error); }
                }, "sibench-index-shutdown");
                Runtime.getRuntime().addShutdownHook(shutdown);
                try {
                    out.println("index-server " + backend.describe().name() + " on port " + server.port());
                    out.flush();
                    server.awaitTermination();
                } catch (Exception | Error error) {
                    failed = error;
                    throw error;
                } finally {
                    try { Runtime.getRuntime().removeShutdownHook(shutdown); }
                    catch (IllegalStateException shuttingDown) { /* The shutdown hook owns cleanup. */ }
                    // A failed shutdown leaves native calls alive; keep their handles valid.
                    try { if (closing.compareAndSet(false, true)) server.closeWithBackend(); }
                    catch (Exception close) {
                        if (failed == null) throw close;
                        failed.addSuppressed(close);
                    }
                }
                return 0;
            }
            if (args[0].equals("replay-service")) {
                if (profiles.size() != 3)
                    throw new IllegalArgumentException(
                            "replay-service requires REPLAY_CONFIG BENCHMARK REPORT");
                var document = org.sibench.config.SibenchConfig.read(root.resolve(profiles.get(0)));
                ReplayConfig config = ReplayConfig.from(document);
                var service = org.sibench.adapters.ServiceTarget.of(document);
                var result =
                        ServiceReplay.run(
                                BenchmarkSelection.directory(root, document, profiles.get(1)),
                                config,
                                service,
                                root.resolve(profiles.get(2)));
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result.get("result")));
                return 0;
            }
            if (args[0].equals("verify-service")) {
                if (profiles.size() != 3)
                    throw new IllegalArgumentException(
                            "verify-service requires REPLAY_CONFIG BENCHMARK REPORT");
                var document = org.sibench.config.SibenchConfig.read(root.resolve(profiles.get(0)));
                var service = org.sibench.adapters.ServiceTarget.of(document);
                var result =
                        ServiceReplay.verify(
                                BenchmarkSelection.directory(root, document, profiles.get(1)),
                                ReplayConfig.from(document),
                                service,
                                root.resolve(profiles.get(2)));
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result.get("result")));
                return 0;
            }
            if (args[0].equals("analyze-accesses")) {
                if (profiles.size() != 3) throw new IllegalArgumentException(
                        "analyze-accesses requires CONFIG BENCHMARK OUTPUT");
                var document = SibenchConfig.read(root.resolve(profiles.get(0)));
                var accesses = ConfigValues.object(ConfigValues.object(document, "analysis"), "accesses");
                org.sibench.analysis.TraceAccesses.run(BenchmarkSelection.directory(root, document, profiles.get(1)),
                        root.resolve(profiles.get(2)), ConfigValues.positive(accesses, "window_requests"),
                        ConfigValues.positive(accesses, "sort_memory_bytes"));
                out.println(Files.readString(root.resolve(profiles.get(2)).resolve("summary.json")));
                return 0;
            }
            if (args[0].equals("count-access-keys")) {
                if (profiles.isEmpty()) throw new IllegalArgumentException(
                        "count-access-keys requires CONFIG [BENCHMARK ...]");
                var document = SibenchConfig.read(root.resolve(profiles.get(0)));
                var accesses = ConfigValues.object(ConfigValues.object(document, "analysis"), "accesses");
                var directories = new LinkedHashMap<>(BenchmarkSelection.directories(root, document));
                if (profiles.size() > 1) {
                    var selected = profiles.subList(1, profiles.size());
                    if (!directories.keySet().containsAll(selected))
                        throw new IllegalArgumentException("Unknown benchmark selection: " + selected);
                    directories.keySet().retainAll(selected);
                }
                var result = org.sibench.analysis.TraceKeyCounts.run(directories,
                        ConfigValues.positive(accesses, "sort_memory_bytes"));
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result));
                return 0;
            }
            if (args[0].equals("analyze-locality")) {
                if (profiles.size() != 3)
                    throw new IllegalArgumentException(
                            "analyze-locality requires CONFIG BENCHMARK OUTPUT_DIRECTORY");
                var document = SibenchConfig.read(root.resolve(profiles.get(0)));
                org.sibench.analysis.UpdateLocality.run(
                        BenchmarkSelection.directory(root, document, profiles.get(1)),
                        org.sibench.analysis.UpdateLocality.Config.from(document),
                        root.resolve(profiles.get(2)));
                out.println(Files.readString(root.resolve(profiles.get(2)).resolve("summary.json")));
                return 0;
            }
            if (args[0].equals("check-replay")) {
                if (profiles.size() != 2)
                    throw new IllegalArgumentException("check-replay requires REPLAY_CONFIG BENCHMARK");
                var document = org.sibench.config.SibenchConfig.read(root.resolve(profiles.get(0)));
                var result = ReplayInput.check(BenchmarkSelection.directory(root, document, profiles.get(1)), ReplayConfig.from(document));
                out.println(new GsonBuilder().setPrettyPrinting().create().toJson(result));
                return 0;
            }
            if (profiles.isEmpty()) {
                profiles.addAll(ScaleInspector.DEFAULT_PROFILES);
            }
            List<Map<String, Object>> reports = new ArrayList<>();
            for (String profile : profiles) {
                reports.add(ScaleInspector.inspect(root, Path.of(profile)));
            }
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("status", "profiles_valid");
            report.put("workspace_free_bytes", Files.getFileStore(root).getUsableSpace());
            report.put("profiles", reports);
            out.println(
                    new GsonBuilder()
                            .serializeNulls()
                            .setPrettyPrinting()
                            .disableHtmlEscaping()
                            .create()
                            .toJson(report));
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

    private static void printHelp(PrintStream out) {
        printServiceHelp(out);
        out.println(
                "Usage: java -jar build/sibench/sibench.jar inspect-scale [--root PATH] [PROFILE"
                        + " ...]");
        out.println("Root defaults to the working directory. Profiles are relative to root.");
        out.println(
                "Every command accepts --timing FILE: its phase wall clock, event count and the"
                    + " facts noted by the command are appended to that one file, so a whole run"
                    + " leaves a single timing artifact.");
        out.println(
                "       java -jar build/sibench/sibench.jar check-replay [--root PATH]"
                        + " REPLAY_CONFIG BENCHMARK");

    }
}
