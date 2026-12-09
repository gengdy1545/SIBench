package org.sibench.capture;

import static org.junit.Assert.*;

import java.nio.file.*;
import java.util.*;
import org.junit.Test;
import org.sibench.config.*;
import org.sibench.schema.SourceSchema;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexReferenceReplay;
import org.sibench.trace.ProtoTrace;

/** Explicit bounded PG/COS/Pixels preparation, including durable baseline descriptor round-trip. */
public class PixelsPreparationCheck {
    @Test(timeout = 300_000)
    public void parallelConsumersPublishTheSameCsvIdentity() throws Exception {
        Path work = CdcCaptureFixture.prepareHybench(true), root = Path.of("").toRealPath();
        var runtime = ConfigValues.parse(Files.readString(work.resolve("runtime.yaml")));
        var experiment =
                org.sibench.config.ConfigValues.object(
                        org.sibench.config.SibenchConfig.read(
                                java.nio.file.Path.of("config/sibench.yaml")),
                        "pixels_experiment");
        experiment.put("updates", false);
        experiment.put("trace", true);
        experiment.put("workload_requests", 0);
        experiment.put("minimum_workload_requests", 0);
        experiment.put("timeout_seconds", 600);
        runtime.put("pixels_experiment", experiment);
        Path config =
                Files.writeString(
                        work.resolve("restore.json"), new com.google.gson.Gson().toJson(runtime));
        Path restored = work.resolve("restored");
        PixelsExperiment.run(root, config, null, work.resolve("baseline-cache"), restored);
        assertFalse(Files.exists(restored.resolve("input.json")));
        var manifest =
                com.google.gson.JsonParser.parseString(
                                Files.readString(restored.resolve("trace/manifest.json")))
                        .getAsJsonObject();
        assertEquals(8706, manifest.get("baseline_rows").getAsLong());
        var csv = CsvInput.open(work.resolve("csv"));
        var tables =
                SourceSchema.hybench(root.resolve("benchmark/HyBench-2024")).tables().stream()
                        .map(SourceSchema.Table::name)
                        .toList();
        try (var index = new IndexReferenceReplay(true, false)) {
            ProtoTrace.source(restored.resolve("trace"), manifest, "baseline")
                    .read(index::acceptCommitted);
            for (var item : csv.manifest().getAsJsonObject("baseline_files").entrySet()) {
                var file = item.getValue().getAsJsonObject();
                if (!file.has("table")) continue;
                int table = 1 + tables.indexOf(file.get("table").getAsString());
                try (var lines =
                        Files.lines(csv.directory().resolve(file.get("path").getAsString()))) {
                    for (String line : (Iterable<String>) lines::iterator) {
                        long key = Long.parseLong(line.substring(0, line.indexOf(',')));
                        assertNotNull(
                                "Missing baseline key " + table + ":" + key,
                                index.lookupPrimary(table, IndexKey.ofInt(key), 0));
                    }
                }
            }
        }
    }
}
