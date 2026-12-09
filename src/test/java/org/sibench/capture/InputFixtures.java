package org.sibench.capture;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.sibench.config.BenchmarkSelection;
import org.sibench.config.Engine;
import org.sibench.schema.SourceSchema;
import org.sibench.trace.ProtoTrace;
import org.sibench.trace.WorkUnits;

/** Small input artifacts for capture and publication tests; no external storage or engine runs. */
final class InputFixtures {
    private InputFixtures() {}

    static Path hybenchSource() {
        return Path.of("benchmark/HyBench-2024");
    }

    static void hybenchRows(Path data) throws Exception {
        Map<String, String> rows =
                Map.of(
                        "customer.csv",
                                "1,2,female,Alice,30,123,Province,City,1000,1,1,1,0,2023-01-01,2023-01-02 00:00:00",
                        "company.csv",
                                "2,Acme,software_IT,10,100000,123,Province,City,1,1,1,0,2023-01-01,2023-01-02 00:00:00",
                        "savingAccount.csv", "1,1,2000,0,2023-01-01 00:00:00,",
                        "checkingAccount.csv", "1,1,2000,0,2023-01-01 00:00:00",
                        "transfer.csv", "10,2,1,50,salary ,2023-01-01 00:00:00,",
                        "checking.csv", "20,2,1,50,transfer,2023-01-01 00:00:00",
                        "loanApps.csv", "30,1,100,30,under_review,2023-01-01 00:00:00",
                        "loanTrans.csv", "40,1,30,100,accept,2023-01-01 00:00:00,30,,0");
        for (var row : rows.entrySet())
            Files.writeString(data.resolve(row.getKey()), row.getValue() + "\n");
    }

    static Generation.Input csv(Path output) throws Exception {
        Path root = Path.of("").toRealPath();
        var source = SourceSchema.hybench(root.resolve("benchmark/HyBench-2024"));
        Path data = Files.createDirectories(output.resolve("native/Data_1x"));
        InputFixtures.hybenchRows(data);
        for (String name : HybenchInputs.RUNTIME_INPUTS)
            Files.write(data.resolve(name), new byte[0]);
        Files.createDirectory(output.resolve("load"));
        HybenchInputs.record(
                data,
                source.source().resolve("conf/load_data_pg.sql"),
                output.resolve("load/inputs.json"));
        Files.copy(source.source().resolve("conf/ddl_pg.sql"), output.resolve("schema.sql"));
        var inspected = PixelsInputs.inspect(source, data);
        Files.writeString(output.resolve("pixels-schema.tsv"), inspected.schema().text());
        var rows = new LinkedHashMap<String, Long>();
        source.tables().forEach(table -> rows.put(table.name(), 1L));
        Map<String, Object> parameters = Map.of("customer_number", 1L);
        Files.createDirectory(output.resolve("native/parameters"));
        Files.writeString(
                output.resolve("native/parameters/parameters.toml"),
                new com.moandjiezana.toml.TomlWriter().write(Map.of("1x", parameters)));
        var selection =
                new BenchmarkSelection(
                        root.resolve("config/benchmark/hybench.yaml"),
                        "hybench",
                        BenchmarkSelection.Mode.CDC,
                        Engine.PIXELS,
                        "hybench",
                        java.util.List.of("xp"),
                        root.resolve("unused-trace"),
                        false,
                        null);
        var input =
                new Generation.Input(
                        selection,
                        Map.of("native", Map.of("sf", "1x")),
                        source,
                        root,
                        output,
                        Map.of(),
                        rows,
                        parameters);
        HybenchInputs.publish(
                output,
                input,
                inspected.sha256(),
                Map.of(
                        "benchmark_source",
                        Map.of("commit", source.sourceCommit(), "files", source.fingerprints())));
        return input;
    }

    static Path pixelsBaseline(Path csvDirectory, Path root) throws Exception {
        var csv = CsvInput.open(InputFixtures.csv(csvDirectory).output());
        var document = new JsonObject();
        document.addProperty("kind", "pixels_baseline_input");
        document.addProperty("status", "complete");
        document.addProperty("csv_manifest_sha256", csv.sha256());
        String base = "cos://bucket/sibench/pixels/runs/test/data";
        document.addProperty("data_uri", base);
        document.add(
                "engine",
                new Gson()
                        .toJsonTree(
                                java.util.Map.of(
                                        "java",
                                        java.util.Map.of(
                                                "pixels_commit",
                                                "a".repeat(40),
                                                "pixels_patch_sha256",
                                                "b".repeat(64)))));
        document.add(
                "storage",
                new Gson()
                        .toJsonTree(
                                java.util.Map.of(
                                        "endpoint",
                                        "https://cos.example.com",
                                        "region",
                                        "test",
                                        "bucket",
                                        "bucket")));
        for (String field : List.of("schema", "source_ddl")) {
            var file = csv.manifest().getAsJsonObject(field);
            Files.copy(
                    csv.directory().resolve(file.get("path").getAsString()),
                    root.resolve(file.get("path").getAsString()));
            document.add(field, file);
        }
        document.add("baseline_rows", csv.manifest().get("baseline_rows"));
        document.add("source_evidence", csv.manifest().get("source_evidence"));
        var inventory = new JsonObject();
        inventory.addProperty("max_timestamp", 10);
        inventory.addProperty("index_buckets", 8);
        var files = new JsonArray();
        for (String table : csv.manifest().getAsJsonObject("baseline_rows").keySet()) {
            var file = new JsonObject();
            file.addProperty("table", table);
            file.addProperty("uri", base + "/postgres/" + table + "/v-0-ordered/part.pixels");
            file.addProperty("sha256", "a".repeat(64));
            file.addProperty("bytes", 100);
            file.addProperty("rows", 1);
            file.addProperty("row_groups", 1);
            file.addProperty("max_timestamp", 10);
            files.add(file);
        }
        inventory.add("files", files);
        document.add("inventory", inventory);
        Files.writeString(root.resolve("manifest.json"), document.toString());
        return root;
    }

    static Path emptyTrace(Path directory) throws Exception {
        Files.createDirectories(directory);
        var manifest = new com.google.gson.JsonObject();
        manifest.addProperty("output", "proto");
        manifest.add(
                "value_kinds", new com.google.gson.Gson().toJsonTree(java.util.List.of("row_id")));
        for (String count :
                java.util.List.of(
                        "baseline_rows",
                        "source_work_units",
                        "baseline_operations",
                        "workload_operations",
                        "last_resolved_version")) manifest.addProperty(count, 0);
        var streams = new com.google.gson.JsonObject();
        for (String stream : java.util.List.of("baseline", "workload")) {
            var writer = new ProtoTrace.Writer(directory.resolve(stream + ".pb.zst"), false);
            writer.close();
            streams.add(stream, new com.google.gson.Gson().toJsonTree(ProtoTrace.file(writer)));
            manifest.addProperty(
                    stream + "_trace_sha256",
                    ProtoTrace.identity(writer.logicalSha256(), writer.count()));
        }
        manifest.add("proto_files", streams);
        try (var units =
                new com.github.luben.zstd.ZstdOutputStream(
                        Files.newOutputStream(directory.resolve(WorkUnits.FILE)))) {}
        manifest.addProperty(
                "work_units_sha256",
                java.util.HexFormat.of()
                        .formatHex(org.sibench.config.Digests.digest().digest(new byte[0])));
        Files.writeString(directory.resolve("manifest.json"), manifest.toString());
        return directory;
    }
}
