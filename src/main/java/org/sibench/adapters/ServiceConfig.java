package org.sibench.adapters;

import static org.sibench.config.ConfigValues.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.sibench.config.ObjectStore;

/**
 * What an index server serves ({@code service} of an index_service config). Its {@code backend} is
 * {@code relive} with an embedded client configuration, or {@code rocksdb_cloud}/{@code slatedb}
 * with a {@code storage} URI resolved through the runtime configuration's AWS or COS connection.
 * {@code value} is {@code locator} or {@code row_id}: what an index entry points to. {@code reopen:
 * true} serves an index this server created before instead of a new one: after a restart, or for
 * rocksdb-cloud without its local directory, from the bucket alone. The object-storage backends
 * require {@code wal}: true waits for a synchronized RocksDB-Cloud WAL or a durable SlateDB
 * object-store WAL; false acknowledges from memory. SlateDB requires S3 storage with native
 * conditional writes. Local RocksDB is internal to generation, analysis and validation.
 */
public record ServiceConfig(
        String adapter,
        Path client,
        int clients,
        Path path,
        int port,
        ValueKind value,
        ObjectStore objects,
        boolean reopen,
        boolean wal,
        CloudEngineOptions engine,
        Execution execution,
        int asyncBatchRows) {
    public ServiceConfig(
            String adapter,
            Path client,
            int clients,
            Path path,
            int port,
            ValueKind value,
            ObjectStore objects,
            boolean reopen,
            boolean wal,
            CloudEngineOptions engine,
            Execution execution) {
        this(
                adapter, client, clients, path, port, value, objects, reopen, wal, engine,
                execution, 0);
    }

    /** SIBench service resources, independent of the backend's internal worker pools. */
    public record Execution(int readThreads, int writeThreads, Path statistics) {
        public Execution {
            require(
                    readThreads > 0 && writeThreads > 0,
                    "Execution thread counts must be positive");
            require(statistics != null, "Execution needs a statistics output path");
        }
    }

    public ServiceConfig {
        require(execution != null, "An index service needs execution settings");
        require(port >= 0 && port <= 65535, "Invalid index service port");
        require(
                Set.of("relive", "rocksdb_cloud", "slatedb").contains(adapter),
                "Unknown service backend: " + adapter);
        boolean relive = adapter.equals("relive");
        require(
                asyncBatchRows == 0 || (relive && asyncBatchRows > 0 && asyncBatchRows <= 64),
                "async_batch_rows is for Relive only and must be in 1..64 when enabled");
        require(
                !relive || client != null && clients > 0,
                "Relive needs a client configuration and a positive client count");
        boolean fileBacked = adapter.equals("rocksdb_cloud");
        require(fileBacked == (path != null), "Only RocksDB-Cloud requires a database path");
        require(
                !relive || path == null && objects == null && !reopen && wal,
                "Relive owns its storage, reopening and durability policy");
        require(
                !(adapter.equals("rocksdb_cloud") || adapter.equals("slatedb")) || objects != null,
                "An object-storage backend needs storage settings");
        require(
                !adapter.equals("slatedb") || objects.profile().equals("aws"),
                "SlateDB requires s3:// storage with native conditional writes");
        require(
                wal || adapter.equals("rocksdb_cloud") || adapter.equals("slatedb"),
                "Only object-storage backends can disable the WAL");
        require(
                switch (adapter) {
                    case "rocksdb_cloud" -> engine instanceof CloudEngineOptions.RocksDbCloud;
                    case "slatedb" -> engine instanceof CloudEngineOptions.SlateDb;
                    default -> engine == null;
                },
                "Engine options must match the selected backend");
    }

    /** A server with visible mutation acknowledgements and versioned reads. */
    public static ServiceConfig ofServer(Path root, Path path, Map<String, Object> runtime)
            throws java.io.IOException {
        Map<String, Object> document = parse(Files.readString(root.resolve(path)));
        allowKeys(
                document,
                Set.of("schema_version", "purpose", "service", "execution", "engine"),
                "index service");
        require(integer(document, "schema_version") == 1, "Expected index service config v1");
        require(
                string(document, "purpose").equals("index_service"),
                "Expected index_service purpose");
        var settings = object(document, "execution");
        allowKeys(settings, Set.of("read_threads", "write_threads", "statistics"), "index service");
        var execution =
                new Execution(
                        Math.toIntExact(positive(settings, "read_threads")),
                        Math.toIntExact(positive(settings, "write_threads")),
                        root.resolve(string(settings, "statistics")));
        var service = object(document, "service");
        allowKeys(
                service,
                Set.of(
                        "backend",
                        "client",
                        "clients",
                        "path",
                        "port",
                        "value",
                        "storage",
                        "reopen",
                        "wal",
                        "async_batch_rows"),
                "index service");
        String backend = string(service, "backend");
        require(
                Set.of("relive", "rocksdb_cloud", "slatedb").contains(backend),
                "backend must be relive, rocksdb_cloud or slatedb");
        if (backend.equals("relive")) {
            require(!document.containsKey("engine"), "Relive owns its engine configuration");
            allowKeys(
                    service,
                    Set.of("backend", "client", "clients", "port", "value", "async_batch_rows"),
                    "index service");
            return new ServiceConfig(
                    backend,
                    root.resolve(string(service, "client")),
                    Math.toIntExact(positive(service, "clients")),
                    null,
                    Math.toIntExact(positive(service, "port")),
                    value(service),
                    null,
                    false,
                    true,
                    null,
                    execution,
                    service.containsKey("async_batch_rows")
                            ? Math.toIntExact(positive(service, "async_batch_rows"))
                            : 0);
        }
        require(
                !service.containsKey("client")
                        && !service.containsKey("clients")
                        && !service.containsKey("async_batch_rows"),
                "client settings are only for Relive");
        require(document.containsKey("engine"), "engine is required for object-storage backends");
        var engine = CloudEngineOptions.parse(backend, object(document, "engine"));
        boolean fileBacked = !backend.equals("slatedb");
        require(
                fileBacked == service.containsKey("path"),
                "path is required only for RocksDB-Cloud");
        for (String key : List.of("storage", "wal"))
            require(service.containsKey(key), key + " is required for object-storage backends");
        String storage = string(service, "storage");
        require(
                !backend.equals("slatedb") || ObjectStore.uri(storage).getScheme().equals("s3"),
                "SlateDB requires s3:// storage with native conditional writes");
        return new ServiceConfig(
                backend,
                null,
                0,
                fileBacked ? root.resolve(string(service, "path")) : null,
                Math.toIntExact(positive(service, "port")),
                value(service),
                ObjectStore.of(runtime, storage),
                service.containsKey("reopen") && bool(service, "reopen"),
                bool(service, "wal"),
                engine,
                execution);
    }

    /** This server's index, new or reopened. */
    public IndexBackend backend() throws java.io.IOException {
        if (adapter.equals("relive"))
            return new ReliveBackend(client, clients, value, null, asyncBatchRows);
        if (adapter.equals("slatedb"))
            return VersionedIndexBackend.slate(
                    value, objects, reopen, wal, (CloudEngineOptions.SlateDb) engine);
        return reopen
                ? VersionedIndexBackend.openCloud(
                        path, value, objects, wal, (CloudEngineOptions.RocksDbCloud) engine)
                : VersionedIndexBackend.cloud(
                        path, value, objects, wal, (CloudEngineOptions.RocksDbCloud) engine);
    }

    /** The {@code value} entry shared by server and replay-target service mappings. */
    public static ValueKind value(Map<String, Object> service) {
        return switch (string(service, "value")) {
            case "locator" -> ValueKind.LOCATOR;
            case "row_id" -> ValueKind.ROW_ID;
            default -> throw new IllegalArgumentException("value must be locator or row_id");
        };
    }
}
