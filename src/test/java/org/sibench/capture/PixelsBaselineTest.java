package org.sibench.capture;

import static org.junit.Assert.*;
import com.google.gson.*;
import java.nio.file.*;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class PixelsBaselineTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void baselineBindsTheSealedCsvAndRejectsAnotherCapture() throws Exception {
        Path root = fixture();
        var baseline = PixelsBaseline.open(root);
        var cdc = baseline.manifest().deepCopy();
        var evidence = new JsonObject(); evidence.add("csv_manifest_sha256", baseline.manifest().get("csv_manifest_sha256"));
        cdc.add("source_evidence", evidence);
        PixelsBaseline.match(baseline, cdc);
        evidence.addProperty("csv_manifest_sha256", "f".repeat(64));
        assertThrows(java.io.IOException.class, () -> PixelsBaseline.match(baseline, cdc));
        assertEquals("passed", PixelsBaseline.check(root).get("status"));
    }

    /** Binding checks only descriptors; the single conversion read must still reject a same-size change before use. */
    @Test public void conversionRejectsACsvChangedAfterBinding() throws Exception {
        var input = InputFixtures.csv(temporary.newFolder("csv").toPath());
        var csv = CsvInput.bind(input.output());
        var source = CsvInput.source(csv.directory(), csv.manifest());
        PixelsBaseline.convert(csv, source, temporary.getRoot().toPath().resolve("ok"), 1000);
        Path file = input.output().resolve("native/Data_1x/customer.csv");
        String text = Files.readString(file);
        int digit = text.indexOf('1');
        Files.writeString(file, text.substring(0, digit) + '2' + text.substring(digit + 1));
        var changed = CsvInput.bind(input.output());
        var failure = assertThrows(java.io.IOException.class, () -> PixelsBaseline.convert(changed, source,
                temporary.getRoot().toPath().resolve("changed"), 1000));
        assertTrue(failure.getMessage(), failure.getMessage().contains("CSV changed"));
    }

    @Test public void invalidObjectOwnershipCountsAndTimestampsAreRejected() throws Exception {
        Path root = fixture();
        String original = Files.readString(root.resolve("manifest.json"));
        for (String field : List.of("uri", "rows", "max_timestamp", "duplicate", "fraction", "string")) {
            var document = JsonParser.parseString(original).getAsJsonObject();
            var files = document.getAsJsonObject("inventory").getAsJsonArray("files");
            var first = files.get(0).getAsJsonObject();
            switch (field) {
                case "uri" -> first.addProperty("uri", "cos://bucket/outside.pixels");
                case "rows" -> first.addProperty("rows", 2);
                case "max_timestamp" -> first.addProperty("max_timestamp", 11);
                case "duplicate" -> files.add(first.deepCopy());
                case "fraction" -> first.addProperty("bytes", 0.5);
                case "string" -> first.addProperty("bytes", "100");
            }
            Files.writeString(root.resolve("manifest.json"), document.toString());
            assertThrows(field, java.io.IOException.class, () -> PixelsBaseline.open(root));
        }
    }

    @Test public void emptyTablesNeedNoColumnarFilesButNonemptyTablesDo()throws Exception {
        Path root=fixture();
        var document=JsonParser.parseString(Files.readString(root.resolve("manifest.json"))).getAsJsonObject();
        var files=document.getAsJsonObject("inventory").getAsJsonArray("files");
        String table=files.remove(0).getAsJsonObject().get("table").getAsString();
        Files.writeString(root.resolve("manifest.json"),document.toString());
        assertThrows(java.io.IOException.class,()->PixelsBaseline.open(root));
        document.getAsJsonObject("baseline_rows").addProperty(table,0);
        Files.writeString(root.resolve("manifest.json"),document.toString());
        assertEquals(0L,(long)PixelsBaseline.rows(PixelsBaseline.open(root).manifest()).get(table));
        document.getAsJsonObject("baseline_rows").keySet().forEach(t->document.getAsJsonObject("baseline_rows").addProperty(t,0));
        document.getAsJsonObject("inventory").add("files",new JsonArray());
        document.getAsJsonObject("inventory").addProperty("max_timestamp",0);
        Files.writeString(root.resolve("manifest.json"),document.toString());
        assertEquals("passed",PixelsBaseline.check(root).get("status"));
    }

    @Test public void differentStorageAndReaderAreRejected() throws Exception {
        var baseline = PixelsBaseline.open(fixture());
        var profile = org.sibench.config.ConfigValues.parse(baseline.manifest().get("storage").toString());
        var settings = java.util.Map.<String, Object>of("data_storage", java.util.Map.of("profile", profile));
        var identity = org.sibench.config.ConfigValues.parse(baseline.manifest().get("engine").toString());
        PixelsBaseline.deployment(baseline, settings, identity);
        profile.put("bucket", "another-bucket");
        assertThrows(java.io.IOException.class, () -> PixelsBaseline.deployment(baseline, settings, identity));
        profile.put("bucket", "bucket");
        var changed = new java.util.LinkedHashMap<>(identity);
        changed.put("java", java.util.Map.of("pixels_commit", "c".repeat(40), "pixels_patch_sha256", "b".repeat(64)));
        assertThrows(java.io.IOException.class, () -> PixelsBaseline.deployment(baseline, settings, changed));
    }

    @Test public void schemaTamperingAndUnpublishedInputsFail() throws Exception {
        Path root = fixture();
        Files.writeString(root.resolve("pixels-schema.tsv"), "wrong");
        assertThrows(java.io.IOException.class, () -> PixelsBaseline.open(root));
        Files.delete(root.resolve("manifest.json"));
        assertThrows(java.io.IOException.class, () -> PixelsBaseline.open(root));
    }

    @Test public void baselineRequiresExplicitBenchmarkIdentity() throws Exception {
        Path root = fixture();
        var document = PixelsBaseline.open(root).manifest();
        document.getAsJsonObject("source_evidence").remove("benchmark");
        Files.writeString(root.resolve("manifest.json"), document.toString());
        var failure = assertThrows(java.io.IOException.class, () -> PixelsBaseline.open(root));
        assertEquals("Missing input benchmark identity", failure.getMessage());
    }

    private Path fixture() throws Exception {
        return InputFixtures.pixelsBaseline(temporary.newFolder("csv").toPath(), temporary.newFolder("baseline").toPath());
    }

}
