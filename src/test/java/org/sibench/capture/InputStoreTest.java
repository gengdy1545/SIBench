package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.trace.WorkUnits;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

public class InputStoreTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private final Map<String, byte[]> objects = new HashMap<>();
    private java.util.function.Consumer<String> beforeHead = key -> {};
    private java.util.function.Consumer<String> afterGet = key -> {};
    private int uploads;
    private final java.util.List<String> uploadedKeys = new java.util.ArrayList<>();
    private java.util.function.Consumer<String> beforePut = key -> {};
    private java.util.function.Consumer<String> afterPut = key -> {};

    @Test
    public void traceRoundTripUsesOriginalNamesAndPublishesManifestLast() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        try (var store = store()) {
            var receipt = store.publish(trace);
            assertEquals(
                    org.sibench.config.Digests.sha256(trace.resolve("manifest.json")),
                    receipt.get("manifest_sha256"));
            assertEquals(
                    java.util.Set.of(
                            "inputs/baseline.pb.zst",
                            "inputs/workload.pb.zst",
                            "inputs/work-units.jsonl.zst",
                            "inputs/manifest.json"),
                    objects.keySet());
            assertEquals("inputs/manifest.json", uploadedKeys.get(uploadedKeys.size() - 1));
            Path restored = temporary.getRoot().toPath().resolve("restored-trace");
            store.fetch(restored);
            try (var files = Files.list(trace)) {
                for (Path file : files.toList())
                    assertArrayEquals(
                            Files.readAllBytes(file),
                            Files.readAllBytes(restored.resolve(file.getFileName())));
            }
            Files.writeString(trace.resolve("INCOMPLETE"), "not published");
            assertThrows(java.io.IOException.class, () -> store.publish(trace));
        }
    }

    @Test
    public void remoteCorruptionPreventsManifestPublication() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        afterPut =
                key -> {
                    if (key.endsWith("workload.pb.zst")) objects.get(key)[0] ^= 1;
                };
        try (var store = store()) {
            assertTrue(
                    assertThrows(java.io.IOException.class, () -> store.publish(trace))
                            .getMessage()
                            .contains("Remote readback"));
            assertFalse(objects.containsKey("inputs/manifest.json"));
        }
    }

    @Test
    public void tracePublicationRejectsChangedWorkUnitBytes() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        try (var units =
                new com.github.luben.zstd.ZstdOutputStream(
                        Files.newOutputStream(trace.resolve(WorkUnits.FILE)))) {
            units.write("wrong source events".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        }
        try (var store = store()) {
            assertTrue(
                    assertThrows(java.io.IOException.class, () -> store.publish(trace))
                            .getMessage()
                            .contains("work-unit digest"));
            assertTrue(objects.isEmpty());
        }
    }

    @Test
    public void traceManifestCannotSubstitutePayloadHashesOrSizes() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        try (var store = store()) {
            store.publish(trace);
            for (boolean resize : new boolean[] {false, true}) {
                var manifest =
                        com.google.gson.JsonParser.parseString(
                                        Files.readString(trace.resolve("manifest.json")))
                                .getAsJsonObject();
                var payload = manifest.getAsJsonObject("proto_files").getAsJsonObject("workload");
                if (resize) payload.addProperty("bytes", payload.get("bytes").getAsLong() + 1);
                else payload.addProperty("sha256", "0".repeat(64));
                remoteManifest(manifest);
                Path output = temporary.getRoot().toPath().resolve("substituted-" + resize);
                assertThrows(java.io.IOException.class, () -> store.fetch(output));
                assertFalse(Files.exists(output.resolve("manifest.json")));
            }
        }
    }

    @Test
    public void fetchRejectsChangedLogicalWorkUnits() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        try (var store = store()) {
            store.publish(trace);
            var bytes = new java.io.ByteArrayOutputStream();
            try (var compressed = new com.github.luben.zstd.ZstdOutputStream(bytes)) {
                compressed.write(1);
            }
            objects.put("inputs/" + WorkUnits.FILE, bytes.toByteArray());
            Path output = temporary.getRoot().toPath().resolve("bad-units");
            assertTrue(
                    assertThrows(java.io.IOException.class, () -> store.fetch(output))
                            .getMessage()
                            .contains("work-unit digest"));
            assertFalse(Files.exists(output.resolve("manifest.json")));
        }
    }

    @Test
    public void fetchKeepsTheManifestHiddenUntilValidationFinishes() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        Path output = temporary.getRoot().toPath().resolve("download");
        try (var store = store()) {
            store.publish(trace);
            afterGet =
                    key ->
                            assertFalse(
                                    "Download exposed its manifest during validation",
                                    Files.exists(output.resolve("manifest.json")));
            store.fetch(output);
            assertTrue(Files.isRegularFile(output.resolve("manifest.json")));
            try (var files = Files.list(output)) {
                assertEquals(4, files.count());
            }
        }
    }

    @Test
    public void identicalPublicationIsIdempotentAndRestoresOnlyBoundFiles() throws Exception {
        var input = InputFixtures.csv(temporary.newFolder("source").toPath());
        Files.writeString(
                input.output().resolve("private-settings.properties"), "secret=local-only");
        String original = CsvInput.open(input.output()).sha256();
        try (var store = store()) {
            var receipt = store.publish(input.output());
            int firstUploads = uploads;
            assertEquals(receipt, store.publish(input.output()));
            assertEquals(firstUploads, uploads);
            objects.put("inputs/unbound.txt", new byte[] {1});
            Path destination = temporary.getRoot().toPath().resolve("download");
            store.fetch(destination);
            assertFalse(Files.exists(destination.resolve("private-settings.properties")));
            assertFalse(Files.exists(destination.resolve("unbound.txt")));
            assertEquals(original, CsvInput.open(destination).sha256());
            assertThrows(
                    java.nio.file.FileAlreadyExistsException.class, () -> store.fetch(destination));
            assertEquals(original, CsvInput.open(destination).sha256());
        }
    }

    @Test
    public void columnarManifestRoundTripPreservesRemoteBindingsWithoutCopyingData()
            throws Exception {
        Path input =
                InputFixtures.pixelsBaseline(
                        temporary.newFolder("csv").toPath(),
                        temporary.newFolder("baseline").toPath());
        var original = PixelsBaseline.open(input);
        try (var store = store()) {
            assertEquals(3, store.publish(input).get("files"));
            Path output = temporary.getRoot().toPath().resolve("cache");
            store.fetch(output);
            assertEquals(original.sha256(), PixelsBaseline.open(output).sha256());
            assertEquals(
                    original.manifest().get("inventory"),
                    PixelsBaseline.open(output).manifest().get("inventory"));
        }
    }

    @Test
    public void corruptRemoteObjectsCannotPublishALocalManifest() throws Exception {
        var input = InputFixtures.csv(temporary.newFolder("source").toPath());
        try (var store = store()) {
            store.publish(input.output());
            var manifest = CsvInput.open(input.output()).manifest();
            String path =
                    manifest.getAsJsonObject("baseline_files")
                            .getAsJsonObject("customer.csv")
                            .get("path")
                            .getAsString();
            objects.put("inputs/" + path, "bad".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            Path destination = temporary.getRoot().toPath().resolve("failed");
            assertThrows(java.io.IOException.class, () -> store.fetch(destination));
            assertFalse(Files.exists(destination.resolve("manifest.json")));
        }
    }

    @Test
    public void conflictingPublishedManifestIsNeverOverwritten() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        byte[] old = "previous evidence".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        objects.put("inputs/manifest.json", old);
        try (var store = store()) {
            assertThrows(java.io.IOException.class, () -> store.publish(trace));
        }
        assertEquals(0, uploads);
        assertArrayEquals(old, objects.get("inputs/manifest.json"));
    }

    @Test
    public void conflictingPartialPayloadIsNeverOverwritten() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        byte[] old = Files.readAllBytes(trace.resolve("baseline.pb.zst"));
        old[0] ^= 1;
        objects.put("inputs/baseline.pb.zst", old);
        try (var store = store()) {
            assertThrows(java.io.IOException.class, () -> store.publish(trace));
        }
        assertArrayEquals(old, objects.get("inputs/baseline.pb.zst"));
        assertFalse(objects.containsKey("inputs/manifest.json"));
    }

    @Test
    public void concurrentCreationCannotOverwriteAnotherPublisher() throws Exception {
        Path trace = InputFixtures.emptyTrace(temporary.getRoot().toPath().resolve("trace"));
        byte[] competing = {4, 2};
        beforePut =
                key -> {
                    if (key.endsWith("baseline.pb.zst")) objects.put(key, competing);
                };
        try (var store = store()) {
            assertEquals(
                    412, assertThrows(S3Exception.class, () -> store.publish(trace)).statusCode());
        }
        assertArrayEquals(competing, objects.get("inputs/baseline.pb.zst"));
        assertFalse(objects.containsKey("inputs/manifest.json"));
    }

    @Test
    public void malformedPathsAndSizesFailBeforeCreatingAnyOutput() throws Exception {
        for (String mode : new String[] {"traversal", "reserved", "overlap", "size", "duplicate"}) {
            var document = new com.google.gson.JsonObject();
            document.addProperty("kind", "pixels_cdc_input");
            var file = new com.google.gson.JsonObject();
            file.addProperty("path", "data");
            file.addProperty("bytes", 0);
            file.addProperty("sha256", "0".repeat(64));
            switch (mode) {
                case "traversal" -> file.addProperty("path", "../outside");
                case "reserved" -> file.addProperty("path", "manifest.json");
                case "size" -> file.addProperty("bytes", "0");
                default -> {}
            }
            document.add("schema", file);
            if (mode.equals("overlap") || mode.equals("duplicate")) {
                var second = file.deepCopy();
                second.addProperty("path", mode.equals("overlap") ? "data/child" : "data");
                second.addProperty("sha256", "1".repeat(64));
                document.add("source_ddl", second);
            }
            remoteManifest(document);
            Path output = temporary.getRoot().toPath().resolve("output-" + mode);
            try (var store = store()) {
                assertThrows(java.io.IOException.class, () -> store.fetch(output));
            }
            assertFalse(Files.exists(output));
        }
        assertFalse(Files.exists(temporary.getRoot().toPath().resolve("outside")));
    }

    private void remoteManifest(com.google.gson.JsonObject document) {
        objects.put(
                "inputs/manifest.json",
                document.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    public void multipartStreamsExactRangesAndAbortsOnFailure() throws Exception {
        Path file = temporary.newFile("multipart").toPath();
        long size = (64L << 20) + 1;
        try (var data = new java.io.RandomAccessFile(file.toFile(), "rw")) {
            data.setLength(size);
        }
        String sha256 = org.sibench.config.Digests.sha256(file);
        for (String mode : new String[] {"complete", "fail", "changed"}) {
            var events = new java.util.ArrayList<String>();
            var client =
                    (S3Client)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    S3Client.class.getClassLoader(),
                                    new Class<?>[] {S3Client.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "close" -> null;
                                                case "createMultipartUpload" ->
                                                        CreateMultipartUploadResponse.builder()
                                                                .uploadId("upload")
                                                                .build();
                                                case "uploadPart" -> {
                                                    var request = (UploadPartRequest) args[0];
                                                    events.add("part-" + request.partNumber());
                                                    if (mode.equals("fail")
                                                            && request.partNumber() == 2)
                                                        throw S3Exception.builder()
                                                                .statusCode(503)
                                                                .message("injected")
                                                                .build();
                                                    long expected =
                                                            request.partNumber() == 1
                                                                    ? 64L << 20
                                                                    : 1;
                                                    assertEquals(
                                                            expected,
                                                            request.contentLength().longValue());
                                                    var body = (RequestBody) args[1];
                                                    for (int attempt = 0; attempt < 2; attempt++)
                                                        try (var stream =
                                                                body.contentStreamProvider()
                                                                        .newStream()) {
                                                            assertEquals(
                                                                    expected,
                                                                    stream.transferTo(
                                                                            java.io.OutputStream
                                                                                    .nullOutputStream()));
                                                        }
                                                    yield UploadPartResponse.builder()
                                                            .eTag("part-" + request.partNumber())
                                                            .build();
                                                }
                                                case "completeMultipartUpload" -> {
                                                    assertEquals(
                                                            "*",
                                                            ((CompleteMultipartUploadRequest)
                                                                            args[0])
                                                                    .ifNoneMatch());
                                                    var parts =
                                                            ((CompleteMultipartUploadRequest)
                                                                            args[0])
                                                                    .multipartUpload()
                                                                    .parts();
                                                    assertEquals(
                                                            java.util.List.of(1, 2),
                                                            parts.stream()
                                                                    .map(CompletedPart::partNumber)
                                                                    .toList());
                                                    events.add("complete");
                                                    yield CompleteMultipartUploadResponse.builder()
                                                            .build();
                                                }
                                                case "abortMultipartUpload" -> {
                                                    events.add("abort");
                                                    yield AbortMultipartUploadResponse.builder()
                                                            .build();
                                                }
                                                default -> throw new AssertionError(method);
                                            });
            try (var store = new InputStore(client, "test", "inputs/")) {
                switch (mode) {
                    case "fail" ->
                            assertThrows(
                                    S3Exception.class,
                                    () -> store.upload(file, "inputs/object", size, sha256));
                        // Bytes differing from the validated digest never complete an object.
                    case "changed" ->
                            assertThrows(
                                    java.io.IOException.class,
                                    () ->
                                            store.upload(
                                                    file, "inputs/object", size, "0".repeat(64)));
                    default -> store.upload(file, "inputs/object", size, sha256);
                }
            }
            assertEquals(
                    switch (mode) {
                        case "complete" -> java.util.List.of("part-1", "part-2", "complete");
                        case "fail" -> java.util.List.of("part-1", "part-2", "abort");
                        default -> java.util.List.of("part-1", "abort");
                    },
                    events);
        }
    }

    @Test
    public void publishNeverStoresBytesThatChangedAfterValidation() throws Exception {
        var input = InputFixtures.csv(temporary.newFolder("source").toPath());
        var file =
                CsvInput.open(input.output())
                        .manifest()
                        .getAsJsonObject("baseline_files")
                        .getAsJsonObject("customer.csv");
        Path csv = input.output().resolve(file.get("path").getAsString());
        String key = "inputs/" + file.get("path").getAsString();
        // The payload changes, keeping its size, between validation and its upload.
        beforeHead =
                head -> {
                    if (!head.equals(key)) return;
                    try {
                        byte[] bytes = Files.readAllBytes(csv);
                        bytes[0] ^= 1;
                        Files.write(csv, bytes);
                    } catch (java.io.IOException error) {
                        throw new java.io.UncheckedIOException(error);
                    }
                };
        try (var store = store()) {
            assertThrows(java.io.IOException.class, () -> store.publish(input.output()));
        }
        assertFalse("Changed source bytes must never be uploaded", objects.containsKey(key));
    }

    private InputStore store() throws Exception {
        var client =
                (S3Client)
                        java.lang.reflect.Proxy.newProxyInstance(
                                S3Client.class.getClassLoader(),
                                new Class<?>[] {S3Client.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "close" -> null;
                                            case "headObject" -> {
                                                beforeHead.accept(
                                                        ((HeadObjectRequest) args[0]).key());
                                                byte[] data =
                                                        objects.get(
                                                                ((HeadObjectRequest) args[0])
                                                                        .key());
                                                if (data == null)
                                                    throw NoSuchKeyException.builder()
                                                            .statusCode(404)
                                                            .message("missing")
                                                            .build();
                                                yield HeadObjectResponse.builder()
                                                        .contentLength((long) data.length)
                                                        .build();
                                            }
                                            case "putObject" -> {
                                                var request = (PutObjectRequest) args[0];
                                                assertEquals("*", request.ifNoneMatch());
                                                beforePut.accept(request.key());
                                                if (objects.containsKey(request.key()))
                                                    throw S3Exception.builder()
                                                            .statusCode(412)
                                                            .message("already exists")
                                                            .build();
                                                try (var stream =
                                                        ((RequestBody) args[1])
                                                                .contentStreamProvider()
                                                                .newStream()) {
                                                    objects.put(
                                                            ((PutObjectRequest) args[0]).key(),
                                                            stream.readAllBytes());
                                                }
                                                uploads++;
                                                uploadedKeys.add(request.key());
                                                afterPut.accept(request.key());
                                                yield PutObjectResponse.builder()
                                                        .eTag("test")
                                                        .build();
                                            }
                                            case "getObject" -> {
                                                String key = ((GetObjectRequest) args[0]).key();
                                                byte[] data = objects.get(key);
                                                if (data == null)
                                                    throw NoSuchKeyException.builder()
                                                            .statusCode(404)
                                                            .message("missing")
                                                            .build();
                                                yield new ResponseInputStream<>(
                                                        GetObjectResponse.builder()
                                                                .contentLength((long) data.length)
                                                                .build(),
                                                        AbortableInputStream.create(
                                                                new ByteArrayInputStream(data) {
                                                                    @Override
                                                                    public void close() {
                                                                        afterGet.accept(key);
                                                                    }
                                                                }));
                                            }
                                            default ->
                                                    throw new AssertionError(
                                                            "Unexpected object-store call: "
                                                                    + method);
                                        });
        return new InputStore(client, "test", "inputs/");
    }
}
