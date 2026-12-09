package org.sibench.capture;

import static org.sibench.config.ConfigValues.require;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import org.sibench.config.Engine;

/** Recovery is limited to a retained Sysbench source interrupted before CDC setup. */
record CdcRecovery(Path working, Path input) {
    static CdcRecovery verify(Generation.Plan plan, Path working, Path input) throws Exception {
        working = working.toRealPath();
        input = input.toRealPath();
        var selected = plan.inputs().get(0);
        require(
                selected.selection().benchmark().equals("sysbench"),
                "Source recovery requires Sysbench");
        InputFiles.requireSeparate(working, selected.output());
        InputFiles.requireSeparate(
                input,
                CdcPreparation.inputDirectory(
                        selected.output(), plan.engines().get(Engine.PIXELS).settings()));
        for (String file : List.of("manifest.json", "cdc", "result.json"))
            require(
                    !Files.exists(input.resolve(file)),
                    "Source recovery requires an unfinished pre-CDC input: " + file);
        require(
                !Files.exists(working.resolve("sink")),
                "Source recovery cannot resume an existing CDC sink");
        require(
                !Files.exists(working.resolve(selected.selection().singleWorkload())),
                "Source workload has already started");
        require(
                Files.isRegularFile(working.resolve("load/prepare.command")),
                "Missing original source prepare evidence");
        require(
                Files.isRegularFile(working.resolve("database/data/PG_VERSION"))
                        && !Files.exists(working.resolve("database/data/postmaster.pid")),
                "Source recovery requires a stopped retained database");
        require(
                !Files.exists(input.resolve("baseline-input/manifest.json")),
                "Use a sealed input directly; this recovery handles interrupted CSV export");
        var prior = read(input.resolve("effective-config.json"));
        var expected = new Gson().toJsonTree(selected.document()).getAsJsonObject();
        var previous = prior.getAsJsonObject("benchmark").deepCopy();
        // Relocation changes paths, not the data generator or its workload.
        for (var benchmark : List.of(previous, expected)) {
            benchmark.remove("artifacts");
            benchmark.getAsJsonObject("native").remove("build_directory");
        }
        require(previous.equals(expected), "Retained source benchmark configuration differs");
        require(
                read(input.resolve("client-build.json"))
                        .equals(new Gson().toJsonTree(selected.buildIdentity())),
                "Retained source client build differs");
        require(
                read(input.resolve("engine-build.json"))
                        .equals(
                                new Gson()
                                        .toJsonTree(plan.engines().get(Engine.PIXELS).identity())),
                "Retained source engine build differs");
        return new CdcRecovery(working, input);
    }

    void relocateDatabase(Path destination) throws Exception {
        // An exclusive durable claim prevents two recovery controllers adopting the same source.
        OutputFiles.json(
                working.resolve("recovery-claim.json"),
                Map.of("destination", destination.toString(), "input", input.toString()));
        Files.createDirectory(destination);
        Path old = working.resolve("database");
        // Preserve original failure diagnostics at their original paths; move only the large PG
        // data.
        try (var files = Files.list(old)) {
            for (var file : files.filter(Files::isRegularFile).toList())
                Files.copy(file, destination.resolve(file.getFileName()));
        }
        Files.move(
                old.resolve("data"),
                destination.resolve("data"),
                java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        Path load = Files.createDirectory(destination.getParent().resolve("load"));
        try (var files = Files.list(working.resolve("load"))) {
            for (var file : files.filter(Files::isRegularFile).toList())
                Files.copy(file, load.resolve(file.getFileName()));
        }
    }

    static void requireBeforeCapture(Connection database) throws Exception {
        try (var sql = database.createStatement();
                var rows =
                        sql.executeQuery(
                                """
                SELECT to_regclass('public.sibench_marker') IS NULL
                  AND NOT EXISTS (SELECT FROM pg_publication)
                  AND NOT EXISTS (SELECT FROM pg_replication_slots)
                """)) {
            require(
                    rows.next() && rows.getBoolean(1),
                    "Retained database has already entered CDC setup");
        }
    }

    static JsonObject read(Path path) throws Exception {
        return JsonParser.parseString(Files.readString(path)).getAsJsonObject();
    }
}
