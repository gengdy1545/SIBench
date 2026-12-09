package org.sibench.config;

import static org.junit.Assert.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.analysis.UpdateLocality;
import org.sibench.replay.ReplayConfig;
import org.sibench.replay.ServiceTarget;
import org.yaml.snakeyaml.Yaml;

public class SibenchConfigTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void nativeJvmFilesAndLoadNamesAreResolvedWithoutHeapRewriting() throws Exception {
        var root = Path.of("").toAbsolutePath();
        var settings =
                ConfigValues.parse(
                        Files.readString(root.resolve("config/engine/pixels/pixels.yaml")));
        settings.keySet().removeAll(java.util.Set.of("schema_version", "purpose", "engine"));
        var load =
                new java.util.LinkedHashMap<String, Object>(
                        Map.of(
                                "consumer_thread_num",
                                3,
                                "row_num",
                                16,
                                "encoding_level",
                                1,
                                "nulls_padding",
                                true));
        settings.put("load", load);
        Path jvm =
                Files.writeString(
                        temporary.getRoot().toPath().resolve("load.config"),
                        "# native options\n-Xmx768m\n-XX:+UseSerialGC -Dexample=value\n");
        var files = ConfigValues.object(settings, "jvm");
        files.put("load", jvm.toString());
        settings.put("jvm", files);
        var resolved = PixelsConfig.read(root.resolve("config/engine/pixels"), settings);
        assertEquals(
                java.util.List.of("-Xmx768m", "-XX:+UseSerialGC", "-Dexample=value"),
                ConfigValues.object(resolved, "jvm").get("load"));
        assertEquals(
                Map.of(
                        "row_num",
                        "16",
                        "consumer_thread_num",
                        "3",
                        "encoding_level",
                        "1",
                        "nulls_padding",
                        "true"),
                PixelsConfig.loadOptions(load));
        load.put("threads", 4);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsConfig.read(root.resolve("config/engine/pixels"), settings));
        for (var invalid :
                java.util.List.of(
                        java.util.List.of("-Xmx1g", "-Xmx2g"),
                        java.util.List.of("-cp", "elsewhere"),
                        java.util.List.of("-Dsibench.trace.token=x"),
                        java.util.List.of("-Xmx256m -Xmx4g")))
            assertThrows(IllegalArgumentException.class, () -> PixelsConfig.jvmOptions(invalid));
    }

    @Test
    public void remoteHostPortMustFitTheNetworkPortRange() throws Exception {
        var root = Path.of("").toAbsolutePath();
        var settings =
                new java.util.LinkedHashMap<>(
                        ConfigValues.parse(
                                Files.readString(
                                        root.resolve("config/engine/pixels/pixels.yaml"))));
        settings.remove("schema_version");
        settings.remove("purpose");
        settings.remove("engine");
        settings.put("pixels_host", "host:65536");
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> PixelsConfig.read(root.resolve("config/engine/pixels"), settings));
        assertTrue(failure.getMessage(), failure.getMessage().contains("host port"));
    }

    @Test
    public void pixelsDataStorageAcceptsOnlyCanonicalFileAndCosUris() throws Exception {
        Path root = Path.of("").toAbsolutePath();
        var settings =
                new java.util.LinkedHashMap<>(
                        ConfigValues.parse(
                                Files.readString(
                                        root.resolve("config/engine/pixels/pixels.yaml"))));
        settings.keySet().removeAll(java.util.Set.of("schema_version", "purpose", "engine"));
        settings.put("data_storage", "cos://bucket/sibench/pixels");
        var resolved = PixelsConfig.read(root.resolve("config/engine/pixels"), settings);
        assertEquals("cos://bucket/sibench/pixels", resolved.get("data_storage"));
        settings.put("data_storage", "file:///mnt/pixels");
        assertEquals(
                "file:///mnt/pixels",
                PixelsConfig.read(root.resolve("config/engine/pixels"), settings)
                        .get("data_storage"));
        settings.put("data_storage", "cos://bucket/sibench/../outside");
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsConfig.read(root.resolve("config/engine/pixels"), settings));
        settings.put("data_storage", "s3://bucket/sibench/pixels");
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        PixelsConfig.read(
                                                root.resolve("config/engine/pixels"), settings))
                        .getMessage()
                        .contains("supports file:// and cos://"));
    }

    private static Map<String, Object> cosRuntime(Map<String, Object> overrides) {
        var cos =
                new java.util.LinkedHashMap<String, Object>(
                        Map.of(
                                "endpoint",
                                "https://cos.example.com",
                                "region",
                                "ap-test",
                                "addressing",
                                "virtual_hosted",
                                "access_key_env",
                                "TEST_COS_ID",
                                "secret_key_env",
                                "TEST_COS_KEY"));
        cos.putAll(overrides);
        return SibenchConfig.of(
                Map.of(
                        "schema_version",
                        1,
                        "purpose",
                        "sibench",
                        "object_storage",
                        Map.of("cos", cos)));
    }

    @Test
    public void pixelsCosStorageNamesRuntimeCredentialsInsteadOfHoldingThem() {
        var properties =
                PixelsConfig.storageProperties(cosRuntime(Map.of()), "cos://bucket/sibench/pixels");
        assertEquals(
                Map.of(
                        "cos.endpoint",
                        "https://cos.example.com",
                        "cos.region",
                        "ap-test",
                        "cos.access.key",
                        "${TEST_COS_ID}",
                        "cos.secret.key",
                        "${TEST_COS_KEY}"),
                properties);
        assertEquals(
                java.util.List.of("TEST_COS_ID", "TEST_COS_KEY"),
                PixelsConfig.storageVariables(properties, "cos"));
        var session =
                PixelsConfig.storageProperties(
                        cosRuntime(Map.of("session_token_env", "TEST_COS_TOKEN")),
                        "cos://bucket/p");
        assertEquals("${TEST_COS_TOKEN:-}", session.get("cos.session.token"));
        PixelsConfig.storageVariables(session, "cos");
        assertEquals(
                Map.of(),
                PixelsConfig.storageProperties(cosRuntime(Map.of()), "file:///mnt/pixels"));
        // COS storage needs the runtime connection, and its virtual-hosted addressing is all Pixels
        // supports.
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsConfig.storageProperties(
                                SibenchConfig.of(Map.of("schema_version", 1, "purpose", "sibench")),
                                "cos://bucket/p"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsConfig.storageProperties(
                                cosRuntime(Map.of("addressing", "path")), "cos://bucket/p"));
        // The connection is never a Pixels override.
        for (String key : PixelsConfig.STORAGE_KEYS)
            assertThrows(
                    key,
                    IllegalArgumentException.class,
                    () -> PixelsConfig.pixelsProperties(Map.of(key, "value")));
    }

    @Test
    public void aPixelsHostAcceptsOnlyCredentialReferences() {
        var valid =
                PixelsConfig.storageProperties(
                        cosRuntime(Map.of("session_token_env", "TEST_COS_TOKEN")),
                        "cos://bucket/p");
        for (var invalid :
                java.util.List.of(
                        Map.of("cos.access.key", "plain-secret"),
                        Map.of("cos.secret.key", "${A}${B}"),
                        Map.of("cos.session.token", "${TEST_COS_TOKEN}"),
                        Map.of("cos.endpoint", "ftp://cos.example.com"),
                        Map.of("cos.region", "ap\nother=1"),
                        Map.of("cos.other", "x"))) {
            var storage = new java.util.LinkedHashMap<>(valid);
            storage.putAll(invalid);
            assertThrows(
                    invalid.toString(),
                    IllegalArgumentException.class,
                    () -> PixelsConfig.storageVariables(storage, "cos"));
        }
        var missing = new java.util.LinkedHashMap<>(valid);
        missing.remove("cos.secret.key");
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsConfig.storageVariables(missing, "cos"));
        assertThrows(
                IllegalArgumentException.class, () -> PixelsConfig.storageVariables(valid, "file"));
        assertEquals(java.util.List.of(), PixelsConfig.storageVariables(Map.of(), "file"));
    }

    @Test
    public void pixelsServicePortsCanBeFixedWithoutExposingOtherOwnedProperties() {
        assertEquals(
                Map.of("metadata.server.port", "18801", "retina.server.port", "18802"),
                PixelsConfig.pixelsProperties(
                        Map.of("metadata.server.port", "18801", "retina.server.port", "18802")));
        for (String invalid : java.util.List.of("0", "-1", "65536", "18801\nother=1", "abc"))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsConfig.pixelsProperties(Map.of("metadata.server.port", invalid)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsConfig.pixelsProperties(
                                Map.of(
                                        "metadata.server.port",
                                        "18801",
                                        "retina.server.port",
                                        "18801")));
        for (String owned :
                java.util.List.of(
                        "metadata.server.host",
                        "etcd.hosts",
                        "metadata.db.url",
                        "index.rocksdb.data.path",
                        "retina.enable",
                        "retina.buffer.object.storage.folder",
                        "retina.tile.visibility.capacity"))
            assertThrows(
                    owned,
                    IllegalArgumentException.class,
                    () -> PixelsConfig.pixelsProperties(Map.of(owned, "elsewhere")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsConfig.pixelsProperties(
                                Map.of("node.virtual.num", "1\nretina.storage.gc.enabled=true")));
    }

    @Test
    public void protoFileLimitIsAValidatedEngineOverride() {
        assertEquals(
                Map.of("sink.proto.maxRecords", "2"),
                PixelsConfig.sinkProperties(Map.of("sink.proto.maxRecords", "2")));
        for (String value : java.util.List.of("0", "-1", "2147483648"))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsConfig.sinkProperties(Map.of("sink.proto.maxRecords", value)));
    }

    @Test
    public void sinkOverridesCannotFilterRewriteOrOwnSourceEventsOrHideTypos() {
        var accepted = new java.util.ArrayList<String>();
        for (String key :
                java.util.List.of(
                        "debezium.skipped.operations",
                        "debezium.column.exclude.list",
                        "debezium.unknown",
                        "sink.unknown",
                        "debezium.column.truncate.to.1.chars",
                        "debezium.snapshot.mode",
                        "debezium.database.port",
                        "sink.query.url",
                        "sink.trans.mode",
                        "debezium.offset.storage.file.filename",
                        "bootstrap.servers")) {
            try {
                PixelsConfig.sinkProperties(Map.of(key, "x"));
                accepted.add(key);
            } catch (IllegalArgumentException expected) {
            }
        }
        assertEquals(java.util.List.of(), accepted);
        assertEquals(
                Map.of("sink.retina.client", "8"),
                PixelsConfig.sinkProperties(Map.of("sink.retina.client", "8")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsConfig.sinkProperties(
                                Map.of("sink.retina.client", "8\ndebezium.skipped.operations=u")));
    }

    @Test
    public void replayServiceAndAnalysisUseTheSameConfiguration() throws Exception {
        Path root = Path.of("").toAbsolutePath();
        Path config = root.resolve("config/sibench.yaml");
        var document = SibenchConfig.read(config);
        BenchmarkSelection.read(root, document);
        for (var engine : java.util.List.of(Engine.POSTGRES, Engine.ROCKSDB))
            SibenchConfig.engine(root, document, engine);
        ReplayConfig.from(document);
        ServiceTarget.of(document);
        UpdateLocality.Config.from(document);
        // Read documents are immutable; a variant starts from a copy.
        var variant = new java.util.LinkedHashMap<>(document);
        variant.put(
                "replay",
                Map.of(
                        "client_count",
                        3,
                        "max_in_flight",
                        16,
                        "write_batch_bytes",
                        1048576,
                        "write_batch_operations",
                        4,
                        "request_timeout_seconds",
                        5));
        variant.put(
                "target",
                Map.of(
                        "secondary_indexes",
                        Map.of("enabled", false),
                        "service",
                        Map.of("endpoint", "test-host:50599", "value", "row_id")));
        variant.put(
                "analysis",
                Map.of(
                        "layout",
                        Map.of(
                                "entries_per_block",
                                4,
                                "blocks_per_file",
                                8,
                                "sort_memory_bytes",
                                1024),
                        "window",
                        Map.of(
                                "business_changes",
                                3,
                                "heatmap_bins",
                                16,
                                "l0_index_modifications",
                                5)));
        config = temporary.newFile("runtime.yaml").toPath();
        Files.writeString(config, new Yaml().dump(variant));
        assertEquals(3, ReplayConfig.from(SibenchConfig.read(config)).clientCount());
        assertEquals("test-host:50599", ServiceTarget.of(SibenchConfig.read(config)).endpoint());
        var analysis = UpdateLocality.Config.from(SibenchConfig.read(config));
        assertEquals(4, analysis.entriesPerBlock());
        assertEquals(8, analysis.blocksPerFile());
        assertEquals(3, analysis.businessChangesPerWindow());
    }

    @Test
    public void engineConfigsRejectUnknownOptionsAndGeneratorOwnedPostgresSettings()
            throws Exception {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SibenchConfig.of(
                                Map.of(
                                        "schema_version",
                                        1,
                                        "purpose",
                                        "sibench",
                                        "engines",
                                        Map.of("unknown", "unknown.yaml"))));
        Path root = temporary.getRoot().toPath();
        Files.writeString(
                root.resolve("postgres.yaml"),
                "schema_version: 1\npurpose: engine\nengine: postgres\n"
                        + "build_directory: build/services/postgres\nsettings:\n  port: 5432\n");
        var runtime = Map.<String, Object>of("engines", Map.of("postgres", "postgres.yaml"));
        assertThrows(
                IllegalArgumentException.class,
                () -> SibenchConfig.engine(root, runtime, Engine.POSTGRES));
        assertThrows(
                IllegalArgumentException.class,
                () -> SibenchConfig.engine(root, runtime, Engine.ROCKSDB));
        Files.writeString(
                root.resolve("postgres.yaml"),
                "schema_version: 1\npurpose: engine\nengine: postgres\n"
                        + "build_directory: build/services/postgres\nsettings: {}\ndata_directory: data\n");
        assertThrows(
                IllegalArgumentException.class,
                () -> SibenchConfig.engine(root, runtime, Engine.POSTGRES));
    }

    @Test
    public void postgresSettingsCannotRedirectWorkingStateOrDisableSourceTriggers() {
        var accepted = new java.util.ArrayList<String>();
        for (String key :
                java.util.List.of(
                        "data_directory",
                        "hba_file",
                        "ident_file",
                        "external_pid_file",
                        "session_replication_role")) {
            try {
                SibenchConfig.postgresSettings(Map.of(key, "external"));
                accepted.add(key);
            } catch (IllegalArgumentException expected) {
            }
        }
        assertEquals(java.util.List.of(), accepted);
    }

    @Test
    public void nativeConfigurationDoesNotValidateUnusedPixelsExperimentSettings() {
        var runtime =
                Map.<String, Object>of(
                        "schema_version",
                        1,
                        "purpose",
                        "sibench",
                        "pixels_experiment",
                        Map.of("timeout_seconds", -1));
        var document = SibenchConfig.of(runtime);
        assertThrows(
                IllegalArgumentException.class, () -> PixelsExperimentConfig.settings(document));
    }

    @Test
    public void cdcSourceDoesNotReadTargetStorageOrPixelsProperties() throws Exception {
        Path root = temporary.getRoot().toPath();
        Files.writeString(root.resolve("sink.properties"), "sink.proto.maxRecords=2\n");
        Files.writeString(root.resolve("sink-jvm.config"), "-Xmx1g\n");
        var settings =
                new java.util.LinkedHashMap<String, Object>(
                        Map.of(
                                "schema_version",
                                1,
                                "purpose",
                                "engine",
                                "engine",
                                "pixels",
                                "build_directory",
                                "source-build",
                                "source",
                                Map.of("settings", Map.of("shared_buffers", "64MB")),
                                "jvm",
                                Map.of("sink", "sink-jvm.config"),
                                "sink_properties",
                                "sink.properties",
                                "properties",
                                "missing.properties",
                                "data_storage",
                                Map.of("config", "missing-storage.yaml")));
        Files.writeString(root.resolve("pixels.yaml"), new Yaml().dump(settings));
        var runtime = Map.<String, Object>of("engines", Map.of("pixels", "pixels.yaml"));
        var source = SibenchConfig.cdcSource(root, runtime);
        assertEquals(
                "2", ConfigValues.object(source, "sink_properties").get("sink.proto.maxRecords"));
        assertFalse(source.containsKey("data_storage"));
        settings.put(
                "source",
                Map.of(
                        "settings",
                        Map.of("shared_buffers", "64MB"),
                        "input_directory",
                        root.resolve("remote-input").toString()));
        Files.writeString(root.resolve("pixels.yaml"), new Yaml().dump(settings));
        assertEquals(
                root.resolve("remote-input").toString(),
                ConfigValues.object(SibenchConfig.cdcSource(root, runtime), "source")
                        .get("input_directory"));
        for (String invalid : java.util.List.of("relative/input", "/", "/some/../input", "")) {
            settings.put("source", Map.of("settings", Map.of(), "input_directory", invalid));
            Files.writeString(root.resolve("pixels.yaml"), new Yaml().dump(settings));
            assertThrows(
                    IllegalArgumentException.class, () -> SibenchConfig.cdcSource(root, runtime));
        }
        settings.put("source", Map.of("settings", Map.of("wal_level", "minimal")));
        Files.writeString(root.resolve("pixels.yaml"), new Yaml().dump(settings));
        assertThrows(IllegalArgumentException.class, () -> SibenchConfig.cdcSource(root, runtime));
    }

    @Test
    public void rejectsOtherPurposesAndUnknownTopLevelOptions() {
        for (String purpose : new String[] {"index_service"})
            assertThrows(
                    IllegalArgumentException.class,
                    () -> SibenchConfig.of(Map.of("schema_version", 1, "purpose", purpose)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SibenchConfig.of(
                                Map.of(
                                        "schema_version",
                                        1,
                                        "purpose",
                                        "sibench",
                                        "replaay",
                                        Map.of())));
    }

    /**
     * Consumers such as ReplayConfig.from and BenchmarkSelection.directories rely on this instead
     * of validating again.
     */
    @Test
    public void validatedDocumentsAreDeeplyImmutableCopies() {
        var nested = new java.util.LinkedHashMap<String, Object>(Map.of("endpoint", "127.0.0.1:1"));
        var list = new java.util.ArrayList<Object>(java.util.List.of("value"));
        var source =
                new java.util.LinkedHashMap<String, Object>(
                        Map.of(
                                "schema_version",
                                1,
                                "purpose",
                                "sibench",
                                "target",
                                new java.util.LinkedHashMap<>(
                                        Map.of("service", nested, "items", list))));
        var document = SibenchConfig.of(source);
        nested.put("endpoint", "changed");
        list.add("changed");
        source.put("replay", Map.of());
        var target = (Map<?, ?>) document.get("target");
        assertEquals("127.0.0.1:1", ((Map<?, ?>) target.get("service")).get("endpoint"));
        assertEquals(java.util.List.of("value"), target.get("items"));
        assertFalse(document.containsKey("replay"));
        assertThrows(UnsupportedOperationException.class, () -> document.put("replay", Map.of()));
        @SuppressWarnings("unchecked")
        var service = (Map<String, Object>) target.get("service");
        assertThrows(UnsupportedOperationException.class, () -> service.put("endpoint", "changed"));
        @SuppressWarnings("unchecked")
        var items = (java.util.List<Object>) target.get("items");
        assertThrows(UnsupportedOperationException.class, () -> items.add("changed"));
    }
}
