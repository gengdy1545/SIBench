package org.sibench.adapters;

import static org.junit.Assert.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.replay.ServiceTarget;

public class ServiceConfigTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static CloudEngineOptions.SlateDb slateOptions() throws Exception {
        return (CloudEngineOptions.SlateDb)
                CloudEngineOptions.parse(
                        "slatedb",
                        org.sibench.config.ConfigValues.object(
                                org.sibench.config.ConfigValues.parse(
                                        Files.readString(Path.of("config/index/slatedb.yaml"))),
                                "engine"));
    }

    private static Map<String, Object> runtime() {
        // Parsing only: choose an existing environment variable without exposing its value.
        String variable =
                System.getenv().entrySet().stream()
                        .filter(e -> !e.getValue().isEmpty())
                        .map(Map.Entry::getKey)
                        .findFirst()
                        .orElseThrow();
        return Map.of(
                "object_storage",
                Map.of(
                        "aws",
                        Map.of(
                                "endpoint",
                                "http://127.0.0.1:1",
                                "region",
                                "us-east-1",
                                "addressing",
                                "path",
                                "access_key_env",
                                variable,
                                "secret_key_env",
                                variable)));
    }

    @Test
    public void serverPortMustFitTheNetworkPortRange() throws Exception {
        var objects = org.sibench.config.ObjectStore.of(runtime(), "s3://test/test/run");
        var options = slateOptions();
        for (int port : new int[] {-1, 65536}) {
            var error =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    new ServiceConfig(
                                            "slatedb",
                                            null,
                                            0,
                                            null,
                                            port,
                                            ValueKind.ROW_ID,
                                            objects,
                                            false,
                                            true,
                                            options,
                                            new ServiceConfig.Execution(
                                                    4,
                                                    2,
                                                    temporary
                                                            .getRoot()
                                                            .toPath()
                                                            .resolve("stats.jsonl"))));
            assertTrue(error.getMessage(), error.getMessage().contains("port"));
        }
    }

    @Test
    public void serverRejectsUnknownFieldsAndUnsupportedBackendOrStorage() throws Exception {
        Path config = temporary.getRoot().toPath().resolve("index.yaml");
        var template =
                org.sibench.config.ConfigValues.parse(
                        Files.readString(Path.of("config/index/slatedb.yaml")));
        String current =
                "engine: "
                        + new com.google.gson.Gson().toJson(template.get("engine"))
                        + "\n"
                        + """
                schema_version: 1
                purpose: index_service
                execution:
                  read_threads: 4
                  write_threads: 2
                  statistics: statistics.jsonl
                service:
                  backend: slatedb
                  storage: s3://test/test/run
                  wal: true
                  port: 50551
                  value: row_id
                """;
        Files.writeString(config, current);
        var parsed = ServiceConfig.ofServer(temporary.getRoot().toPath(), config, runtime());
        assertEquals("slatedb", parsed.adapter());
        assertEquals(
                new ServiceConfig.Execution(
                        4, 2, temporary.getRoot().toPath().resolve("statistics.jsonl")),
                parsed.execution());
        for (String invalid :
                new String[] {
                    current.replace("read_threads: 4", "read_threads: 0"),
                    current.replace("write_threads: 2", "write_threads: -1"),
                    current.replace("write_threads: 2", "write_threads: 1.5"),
                    current.replace("statistics: statistics.jsonl", "unknown: statistics.jsonl")
                }) {
            Files.writeString(config, invalid);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(temporary.getRoot().toPath(), config, runtime()));
        }
        Files.writeString(config, current + "  unknown_option: true\n");
        var error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                ServiceConfig.ofServer(
                                        temporary.getRoot().toPath(), config, runtime()));
        assertTrue(error.getMessage().contains("Unknown index service option: unknown_option"));

        // Local RocksDB is not a service backend; reject it before resolving storage settings.
        Files.writeString(config, current.replace("backend: slatedb", "backend: rocksdb"));
        error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                ServiceConfig.ofServer(
                                        temporary.getRoot().toPath(), config, Map.of()));
        assertTrue(error.getMessage(), error.getMessage().contains("backend"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ServiceConfig(
                                "rocksdb",
                                null,
                                0,
                                temporary.getRoot().toPath(),
                                0,
                                ValueKind.ROW_ID,
                                null,
                                false,
                                true,
                                null,
                                parsed.execution()));

        // SlateDB requires S3 at both configuration and store-construction boundaries.
        Files.writeString(config, current.replace("s3://test/test/run", "cos://test/test/run"));
        error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                ServiceConfig.ofServer(
                                        temporary.getRoot().toPath(), config, Map.of()));
        assertTrue(error.getMessage().contains("SlateDB requires s3://"));
        var cos =
                new org.sibench.config.ObjectStore(
                        "cos",
                        "http://127.0.0.1:1",
                        "test",
                        "test",
                        "test/run",
                        false,
                        "unused",
                        "unused",
                        "");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ServiceConfig(
                                "slatedb",
                                null,
                                0,
                                null,
                                0,
                                ValueKind.ROW_ID,
                                cos,
                                false,
                                true,
                                slateOptions(),
                                parsed.execution()));
        assertThrows(
                IllegalArgumentException.class,
                () -> SlateDbStore.create(cos, true, slateOptions()));
    }

    @Test
    public void replayTargetIsOnlyAnEndpointAndValueKind() {
        var target =
                ServiceTarget.of(
                        Map.of(
                                "target",
                                Map.of(
                                        "service",
                                        Map.of(
                                                "endpoint",
                                                "127.0.0.1:50551",
                                                "value",
                                                "locator"))));
        assertEquals(new ServiceTarget("127.0.0.1:50551", ValueKind.LOCATOR), target);
        // Backend selection belongs to the index server.
        var document =
                Map.<String, Object>of(
                        "target",
                        Map.of(
                                "service",
                                Map.of(
                                        "endpoint",
                                        "127.0.0.1:50551",
                                        "value",
                                        "row_id",
                                        "backend",
                                        "rocksdb")));
        var error = assertThrows(IllegalArgumentException.class, () -> ServiceTarget.of(document));
        assertTrue(error.getMessage().contains("Unknown target.service option: backend"));
        assertThrows(
                IllegalArgumentException.class, () -> ServiceTarget.of(Map.of("target", Map.of())));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ServiceTarget.of(
                                Map.of("target", Map.of("service", Map.of("value", "row_id")))));
    }

    @Test
    public void objectBackendsKeepTheirSelectedEngineAndRequireStorage() throws Exception {
        Path root = temporary.getRoot().toPath();
        Path config = root.resolve("index.yaml");
        // Parsing requires credentials, but this test never connects or exposes their values.
        String variable =
                System.getenv().entrySet().stream()
                        .filter(e -> !e.getValue().isEmpty())
                        .map(Map.Entry::getKey)
                        .findFirst()
                        .orElseThrow();
        var runtime =
                Map.<String, Object>of(
                        "object_storage",
                        Map.of(
                                "aws",
                                Map.of(
                                        "endpoint",
                                        "http://127.0.0.1:1",
                                        "region",
                                        "us-east-1",
                                        "addressing",
                                        "path",
                                        "access_key_env",
                                        variable,
                                        "secret_key_env",
                                        variable)));
        for (String backend : new String[] {"rocksdb_cloud", "slatedb"}) {
            String base =
                    """
                    schema_version: 1
                    purpose: index_service
                    execution:
                      read_threads: 4
                      write_threads: 2
                      statistics: statistics.jsonl
                    service:
                      backend: %s
                      port: 50551
                      value: row_id
                    """
                            .formatted(backend);
            if (backend.equals("rocksdb_cloud")) base += "  path: index\n";
            // Keep the public YAML as the owner of comparison defaults.
            var template =
                    org.sibench.config.ConfigValues.parse(
                            Files.readString(Path.of("config/index/" + backend + ".yaml")));
            base =
                    "engine: "
                            + new com.google.gson.Gson().toJson(template.get("engine"))
                            + "\n"
                            + base;
            Files.writeString(config, base);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(root, config, runtime));
            String storage = base + "  storage: s3://test/test/run\n";
            Files.writeString(config, storage);
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> ServiceConfig.ofServer(root, config, runtime))
                            .getMessage()
                            .contains("wal"));
            for (boolean wal : new boolean[] {false, true}) {
                Files.writeString(config, storage + "  wal: " + wal + "\n");
                var selected = ServiceConfig.ofServer(root, config, runtime);
                assertEquals(backend, selected.adapter());
                assertEquals("test/run", selected.objects().objectPath());
                assertEquals(wal, selected.wal());
                assertEquals(
                        backend.equals("slatedb") ? null : root.resolve("index"), selected.path());
            }
            String invalidPath = storage + "  wal: true\n";
            invalidPath =
                    backend.equals("slatedb")
                            ? invalidPath + "  path: /mnt/cfs/local-mirror\n"
                            : invalidPath.replace("  path: index\n", "");
            Files.writeString(config, invalidPath);
            assertTrue(
                    assertThrows(
                                    IllegalArgumentException.class,
                                    () -> ServiceConfig.ofServer(root, config, runtime))
                            .getMessage()
                            .contains("path"));
            Files.writeString(config, storage + "  wal: 'false'\n");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(root, config, runtime));
        }
    }

    @Test
    public void embeddedReliveOwnsNoLocalStorageOrWalPolicy() throws Exception {
        Path root = temporary.getRoot().toPath(), config = root.resolve("relive.yaml");
        String base =
                """
                schema_version: 1
                purpose: index_service
                execution:
                  read_threads: 4
                  write_threads: 2
                  statistics: statistics.jsonl
                service:
                  backend: relive
                  client: relive-client.yaml
                  clients: 8
                  port: 50551
                  value: row_id
                """;
        Files.writeString(config, base);
        var selected = ServiceConfig.ofServer(root, config, Map.of());
        assertEquals("relive", selected.adapter());
        assertEquals(root.resolve("relive-client.yaml"), selected.client());
        assertEquals(8, selected.clients());
        assertNull(selected.path());
        assertNull(selected.objects());
        assertTrue(selected.wal());
        for (String forbidden :
                new String[] {
                    "path: local",
                    "storage: cos://bucket/prefix",
                    "wal: false",
                    "reopen: true",
                    "endpoint: http://127.0.0.1:7001"
                }) {
            Files.writeString(config, base + "  " + forbidden + "\n");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(root, config, Map.of()));
        }
        for (String invalid :
                new String[] {
                    base.replace("clients: 8", "clients: 0"),
                    base.replace("clients: 8", "clients: -1"),
                    base.replace("  clients: 8\n", ""),
                    base.replace("  client: relive-client.yaml\n", ""),
                    base.replace(
                            "client: relive-client.yaml\n  clients: 8",
                            "endpoint: http://127.0.0.1:7001")
                }) {
            Files.writeString(config, invalid);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ServiceConfig.ofServer(root, config, Map.of()));
        }
    }
}
