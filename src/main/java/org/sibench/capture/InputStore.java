package org.sibench.capture;

import static org.sibench.capture.InputFiles.MAX_MANIFEST_BYTES;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.DigestInputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import org.sibench.config.Digests;
import org.sibench.config.ObjectStore;
import org.sibench.trace.ProtoTrace;
import org.sibench.trace.WorkUnits;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.*;

/** Publishes original file names and seals each input prefix with its own manifest last. */
public final class InputStore implements AutoCloseable {
    private final S3Client client;
    private final String bucket, prefix;

    public InputStore(ObjectStore store) throws IOException {
        this(
                S3Client.builder()
                        .endpointOverride(URI.create(store.endpoint()))
                        .region(Region.of(store.region()))
                        .credentialsProvider(
                                StaticCredentialsProvider.create(
                                        store.sessionToken().isEmpty()
                                                ? AwsBasicCredentials.create(
                                                        store.accessKey(), store.secretKey())
                                                : AwsSessionCredentials.create(
                                                        store.accessKey(),
                                                        store.secretKey(),
                                                        store.sessionToken())))
                        .serviceConfiguration(
                                S3Configuration.builder()
                                        .pathStyleAccessEnabled(!store.virtualHosted())
                                        .chunkedEncodingEnabled(false)
                                        .build())
                        .overrideConfiguration(
                                c ->
                                        c.apiCallTimeout(Duration.ofMinutes(10))
                                                .apiCallAttemptTimeout(Duration.ofMinutes(3)))
                        .build(),
                store.bucket(),
                store.objectPath());
    }

    InputStore(S3Client client, String bucket, String prefix) throws IOException {
        this.client = client;
        this.bucket = bucket;
        this.prefix =
                name(prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix)
                        + "/";
    }

    public Map<String, Object> publish(Path input) throws Exception {
        input = input.toRealPath();
        var manifest = check(input);
        var payloads = payloads(input, manifest);
        var manifestFile = InputFiles.file(input, input.resolve("manifest.json"));
        require(
                JsonParser.parseString(Files.readString(input.resolve("manifest.json")))
                        .equals(manifest),
                "Input manifest changed during validation");
        // A published prefix belongs to exactly one artifact. Reject another manifest before
        // writes.
        existing("manifest.json", manifestFile);
        for (var entry : payloads.values()) publishFile(input, entry);
        publishFile(input, manifestFile);
        return Map.of(
                "status",
                "published",
                "bucket",
                bucket,
                "object_path",
                prefix,
                "manifest_sha256",
                manifestFile.get("sha256").getAsString(),
                "files",
                payloads.size() + 1);
    }

    private boolean existing(String path, JsonObject entry) throws IOException {
        String key = prefix + path;
        try {
            var head =
                    client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            require(
                    head.contentLength() == InputFiles.number(entry, "bytes"),
                    "Existing input file has a different size: " + path);
        } catch (S3Exception absent) {
            if (absent.statusCode() == 404) return false;
            throw absent;
        }
        verifyRemote(key, InputFiles.number(entry, "bytes"), entry.get("sha256").getAsString());
        return true;
    }

    private void publishFile(Path input, JsonObject entry) throws IOException {
        String path = name(entry.get("path").getAsString());
        if (existing(path, entry)) return;
        long size = InputFiles.number(entry, "bytes");
        String sha256 = digest(entry.get("sha256").getAsString());
        upload(InputFiles.resolve(input, path), prefix + path, size, sha256);
        verifyRemote(prefix + path, size, sha256);
    }

    public Map<String, Object> fetch(Path output) throws Exception {
        byte[] bytes;
        try (var stream =
                client.getObject(
                        GetObjectRequest.builder()
                                .bucket(bucket)
                                .key(prefix + "manifest.json")
                                .build())) {
            bytes = stream.readNBytes(MAX_MANIFEST_BYTES + 1);
        }
        require(bytes.length <= MAX_MANIFEST_BYTES, "Remote input manifest exceeds 16 MiB");
        JsonObject manifest;
        java.util.TreeMap<String, JsonObject> entries;
        try {
            manifest =
                    JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8))
                            .getAsJsonObject();
            entries = descriptors(manifest);
        } catch (RuntimeException malformed) {
            throw new IOException("Invalid remote input manifest", malformed);
        }
        output = output.toAbsolutePath().normalize();
        Files.createDirectories(output.getParent());
        Files.createDirectory(output);
        Path staging = Files.createTempDirectory(output, ".fetch-");
        try {
            // The downloaded manifest stays private until every bound file passes validation.
            Files.write(staging.resolve("manifest.json"), bytes, StandardOpenOption.CREATE_NEW);
            for (var entry : entries.values()) {
                String path = entry.get("path").getAsString();
                Path target = staging.resolve(path);
                Files.createDirectories(target.getParent());
                var digest = Digests.digest();
                var response =
                        client.getObject(
                                GetObjectRequest.builder()
                                        .bucket(bucket)
                                        .key(prefix + path)
                                        .build());
                try (var source = new DigestInputStream(response, digest);
                        var destination =
                                Files.newOutputStream(target, StandardOpenOption.CREATE_NEW)) {
                    long remaining =
                            entry.has("bytes")
                                    ? InputFiles.number(entry, "bytes")
                                    : response.response().contentLength();
                    require(remaining >= 0, "Missing remote input size: " + path);
                    byte[] buffer = new byte[1 << 16];
                    while (remaining > 0) {
                        int count =
                                source.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                        require(count > 0, "Truncated remote input: " + path);
                        destination.write(buffer, 0, count);
                        remaining -= count;
                    }
                    require(source.read() == -1, "Remote input size differs: " + path);
                    if (entry.has("sha256"))
                        require(
                                HexFormat.of()
                                        .formatHex(digest.digest())
                                        .equals(entry.get("sha256").getAsString()),
                                "Remote input content differs: " + path);
                }
            }
            // Trace work units carry a logical digest; other files have physical hashes in the
            // manifest.
            payloads(staging, check(staging));
            try (var filesToPublish = Files.list(staging)) {
                for (Path file :
                        filesToPublish
                                .sorted(
                                        java.util.Comparator.comparing(
                                                path ->
                                                        path.getFileName()
                                                                .toString()
                                                                .equals("manifest.json")))
                                .toList()) Files.move(file, output.resolve(file.getFileName()));
            }
            Files.delete(staging);
        } catch (Exception | Error failure) {
            try {
                Files.deleteIfExists(output.resolve("manifest.json"));
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
        return Map.of(
                "status",
                "passed",
                "manifest_sha256",
                Digests.sha256(bytes),
                "directory",
                output.toString());
    }

    private void verifyRemote(String key, long size, String expected) throws IOException {
        var digest = Digests.digest();
        try (var input =
                new DigestInputStream(
                        client.getObject(
                                GetObjectRequest.builder().bucket(bucket).key(key).build()),
                        digest)) {
            require(
                    input.transferTo(java.io.OutputStream.nullOutputStream()) == size
                            && HexFormat.of().formatHex(digest.digest()).equals(expected),
                    "Remote readback differs: " + key);
        }
    }

    /** Uploads the validated bytes; conditional creation also fences concurrent publishers. */
    void upload(Path file, String key, long size, String sha256) throws IOException {
        var digest = Digests.digest();
        try (var input = Files.newInputStream(file)) {
            if (size <= 64L << 20) {
                byte[] bytes = read(input, digest, size, file, sha256);
                client.putObject(
                        PutObjectRequest.builder().bucket(bucket).key(key).ifNoneMatch("*").build(),
                        RequestBody.fromBytes(bytes));
                return;
            }
            long partBytes = Math.max(64L << 20, (size + 9_999) / 10_000);
            require(partBytes <= 256L << 20, "Input object exceeds multipart capacity");
            String upload =
                    client.createMultipartUpload(
                                    CreateMultipartUploadRequest.builder()
                                            .bucket(bucket)
                                            .key(key)
                                            .build())
                            .uploadId();
            var completed = new ArrayList<CompletedPart>();
            try {
                for (long offset = 0; offset < size; offset += partBytes) {
                    long length = Math.min(partBytes, size - offset);
                    byte[] part =
                            read(
                                    input,
                                    digest,
                                    length,
                                    file,
                                    offset + length == size ? sha256 : null);
                    int number = completed.size() + 1;
                    var response =
                            client.uploadPart(
                                    UploadPartRequest.builder()
                                            .bucket(bucket)
                                            .key(key)
                                            .uploadId(upload)
                                            .partNumber(number)
                                            .contentLength((long) part.length)
                                            .build(),
                                    RequestBody.fromBytes(part));
                    completed.add(
                            CompletedPart.builder()
                                    .partNumber(number)
                                    .eTag(response.eTag())
                                    .build());
                }
                client.completeMultipartUpload(
                        CompleteMultipartUploadRequest.builder()
                                .bucket(bucket)
                                .key(key)
                                .uploadId(upload)
                                .ifNoneMatch("*")
                                .multipartUpload(
                                        CompletedMultipartUpload.builder().parts(completed).build())
                                .build());
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    client.abortMultipartUpload(
                            AbortMultipartUploadRequest.builder()
                                    .bucket(bucket)
                                    .key(key)
                                    .uploadId(upload)
                                    .build());
                } catch (RuntimeException abort) {
                    failure.addSuppressed(abort);
                }
                throw failure;
            }
        }
    }

    /** Reads the next bytes; the last read also requires end of file and the expected digest. */
    private static byte[] read(
            java.io.InputStream input,
            java.security.MessageDigest digest,
            long length,
            Path file,
            String sha256)
            throws IOException {
        byte[] bytes = input.readNBytes(Math.toIntExact(length));
        digest.update(bytes);
        require(
                bytes.length == length
                        && (sha256 == null
                                || input.read() == -1
                                        && HexFormat.of()
                                                .formatHex(digest.digest())
                                                .equals(sha256)),
                "Input changed during publication: " + file);
        return bytes;
    }

    private static JsonObject check(Path input) throws IOException {
        try {
            var manifest = InputFiles.manifest(input).document();
            if (manifest.has("output")) return org.sibench.trace.TraceManifest.read(input);
            return switch (manifest.get("kind").getAsString()) {
                case "hybench_csv_input", "sysbench_csv_input" -> CsvInput.open(input).manifest();
                case "pixels_cdc_input" -> CdcInput.open(input).manifest();
                case "pixels_baseline_input" -> PixelsBaseline.open(input).manifest();
                default -> throw new IOException("Unsupported input artifact kind");
            };
        } catch (RuntimeException malformed) {
            throw new IOException("Invalid input manifest", malformed);
        }
    }

    /** File names and bindings come from the artifact manifest, with no transfer inventory. */
    private static java.util.TreeMap<String, JsonObject> descriptors(JsonObject manifest)
            throws IOException {
        var files = new java.util.TreeMap<String, JsonObject>();
        if (manifest.has("output")) {
            require(
                    manifest.get("output").getAsString().equals("proto"),
                    "Unsupported Trace format");
            for (String stream : java.util.List.of("baseline", "workload")) {
                var descriptor =
                        manifest.getAsJsonObject("proto_files").getAsJsonObject(stream).deepCopy();
                descriptor.addProperty("path", stream + ".pb.zst");
                add(files, descriptor);
            }
            digest(manifest.get("work_units_sha256").getAsString());
            var units = new JsonObject();
            units.addProperty("path", WorkUnits.FILE);
            add(files, units);
        } else {
            require(
                    java.util.Set.of(
                                    "hybench_csv_input",
                                    "sysbench_csv_input",
                                    "pixels_cdc_input",
                                    "pixels_baseline_input")
                            .contains(manifest.get("kind").getAsString()),
                    "Unsupported input artifact kind");
            for (var file : CsvInput.files(manifest)) add(files, file);
            if (manifest.has("cdc_files"))
                manifest.getAsJsonArray("cdc_files").forEach(e -> add(files, e.getAsJsonObject()));
        }
        for (var entry : files.entrySet()) {
            String path = name(entry.getKey());
            require(!path.equals("manifest.json"), "Payload cannot replace the input manifest");
            if (!manifest.has("output") || !path.equals(WorkUnits.FILE)) {
                InputFiles.number(entry.getValue(), "bytes");
                digest(entry.getValue().get("sha256").getAsString());
            }
            for (Path parent = Path.of(path).getParent();
                    parent != null;
                    parent = parent.getParent())
                require(
                        !parent.toString().equals("manifest.json")
                                && !files.containsKey(parent.toString()),
                        "Overlapping input paths");
        }
        return files;
    }

    /**
     * Verify local Trace bindings and resolve the compressed work-unit file's physical identity.
     */
    private static java.util.TreeMap<String, JsonObject> payloads(Path input, JsonObject manifest)
            throws IOException {
        var files = descriptors(manifest);
        if (manifest.has("output")) {
            for (String stream : java.util.List.of("baseline", "workload"))
                ProtoTrace.source(input, manifest, stream);
            Path units = InputFiles.resolve(input, WorkUnits.FILE);
            var physical = Digests.digest();
            var logical = Digests.digest();
            try (var raw = new DigestInputStream(Files.newInputStream(units), physical);
                    var plain =
                            new DigestInputStream(
                                    new com.github.luben.zstd.ZstdInputStream(raw), logical)) {
                plain.transferTo(java.io.OutputStream.nullOutputStream());
            }
            require(
                    HexFormat.of()
                            .formatHex(logical.digest())
                            .equals(manifest.get("work_units_sha256").getAsString()),
                    "Trace work-unit digest differs");
            var file = files.get(WorkUnits.FILE);
            file.addProperty("bytes", Files.size(units));
            file.addProperty("sha256", HexFormat.of().formatHex(physical.digest()));
        }
        return files;
    }

    private static void add(Map<String, JsonObject> files, JsonObject entry) {
        JsonObject previous = files.putIfAbsent(entry.get("path").getAsString(), entry);
        if (previous != null && !previous.equals(entry))
            throw new IllegalArgumentException("Conflicting input file descriptors");
    }

    private static String name(String value) throws IOException {
        require(
                !value.isBlank() && value.indexOf('\\') < 0 && value.indexOf('\0') < 0,
                "Invalid object/input path");
        Path path = Path.of(value);
        require(
                !path.isAbsolute() && path.normalize().toString().equals(value),
                "Noncanonical object/input path");
        for (Path part : path)
            require(
                    !part.toString().equals("..") && !part.toString().equals("."),
                    "Object/input path traversal");
        return value;
    }

    private static String digest(String value) throws IOException {
        require(value.matches("[a-f0-9]{64}"), "Invalid content digest");
        return value;
    }

    private static void require(boolean value, String message) throws IOException {
        if (!value) throw new IOException(message);
    }

    @Override
    public void close() {
        client.close();
    }
}
