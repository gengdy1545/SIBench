package org.sibench.config;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

/** Runtime settings shared by replay, analysis and native generation. */
public final class SibenchConfig {
    private SibenchConfig() {}

    /**
     * A validated, immutable runtime document; consumers rely on that instead of validating again.
     */
    public static Map<String, Object> read(Path path) throws IOException {
        return of(parse(Files.readString(path)));
    }

    /**
     * Validates an in-memory runtime document and returns its immutable copy, as {@link #read} does
     * for files.
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> of(Map<String, Object> document) {
        validate(document);
        return (Map<String, Object>) immutable(document);
    }

    private static Object immutable(Object value) {
        if (value instanceof Map<?, ?> map) {
            var copy = new java.util.LinkedHashMap<Object, Object>();
            for (var entry : map.entrySet()) copy.put(entry.getKey(), immutable(entry.getValue()));
            return java.util.Collections.unmodifiableMap(copy);
        }
        if (value instanceof java.util.List<?> list) {
            var copy = new java.util.ArrayList<Object>();
            for (var item : list) copy.add(immutable(item));
            return java.util.Collections.unmodifiableList(copy);
        }
        return value;
    }

    private static void validate(Map<String, Object> document) {
        require(integer(document, "schema_version") == 1, "Expected SIBench config v1");
        require(string(document, "purpose").equals("sibench"), "Expected sibench purpose");
        allowKeys(
                document,
                Set.of(
                        "schema_version",
                        "purpose",
                        "target",
                        "replay",
                        "analysis",
                        "benchmarks",
                        "engines",
                        "pixels_experiment",
                        "object_storage"),
                "SIBench");
        if (document.containsKey("object_storage"))
            ObjectStore.validate(object(document, "object_storage"));
        if (document.containsKey("benchmarks"))
            BenchmarkSelection.validate(document.get("benchmarks"));
        if (document.containsKey("engines")) {
            var engines = object(document, "engines");
            for (String name : engines.keySet()) {
                Engine.of(name);
                require(
                        !string(engines, name).isBlank(),
                        "Engine config path must not be blank: " + name);
            }
        }
    }

    /**
     * Reads and validates the engine configuration the runtime selects; paths resolve against the
     * project root.
     */
    public static Map<String, Object> engine(Path root, Map<String, Object> runtime, Engine engine)
            throws IOException {
        var engines = object(runtime, "engines");
        String name = engine.configName();
        require(engines.containsKey(name), "No engine configuration selected for " + name);
        Path file = root.resolve(string(engines, name));
        var settings = engineDocument(file, engine);
        switch (engine) {
            case POSTGRES -> {
                requireKeys(settings, Set.of("build_directory", "settings"), name + " engine");
                postgresSettings(object(settings, "settings"));
            }
            case ROCKSDB -> {
                requireKeys(
                        settings,
                        Set.of(
                                "build_directory",
                                "cache_bytes",
                                "write_buffer_bytes",
                                "background_jobs"),
                        name + " engine");
                RocksDbSettings.of(settings);
            }
            case PIXELS ->
                    settings =
                            new java.util.LinkedHashMap<>(
                                    PixelsConfig.read(file.getParent(), settings));
        }
        return java.util.Collections.unmodifiableMap(settings);
    }

    /** File CDC capture consumes only source PostgreSQL and sink settings. */
    public static Map<String, Object> cdcSource(Path root, Map<String, Object> runtime)
            throws IOException {
        Path file = root.resolve(string(object(runtime, "engines"), "pixels"));
        return PixelsConfig.readSource(file.getParent(), engineDocument(file, Engine.PIXELS));
    }

    private static java.util.LinkedHashMap<String, Object> engineDocument(Path file, Engine engine)
            throws IOException {
        String name = engine.configName();
        var document = parse(Files.readString(file));
        require(
                integer(document, "schema_version") == 1
                        && string(document, "purpose").equals("engine")
                        && string(document, "engine").equals(name),
                "Expected " + name + " engine config v1");
        var settings = new java.util.LinkedHashMap<>(document);
        settings.keySet().removeAll(Set.of("schema_version", "purpose", "engine"));
        require(
                !string(settings, "build_directory").isBlank(),
                name + " build_directory must not be blank");
        return settings;
    }

    /**
     * PostgreSQL server settings; the generator owns network endpoints and the capture's query
     * identifiers.
     */
    public static Map<String, String> postgresSettings(Map<String, Object> settings) {
        var result = new java.util.LinkedHashMap<String, String>();
        for (var entry : settings.entrySet()) {
            require(
                    entry.getKey().matches("[a-z_][a-z0-9_.]*"),
                    "Invalid PostgreSQL setting name: " + entry.getKey());
            require(
                    !Set.of(
                                    "listen_addresses",
                                    "port",
                                    "unix_socket_directories",
                                    "data_directory",
                                    "hba_file",
                                    "ident_file",
                                    "external_pid_file",
                                    "session_replication_role")
                            .contains(entry.getKey()),
                    "PostgreSQL setting is assigned by the generator: " + entry.getKey());
            Object value = entry.getValue();
            require(
                    value instanceof String || value instanceof Number || value instanceof Boolean,
                    "PostgreSQL setting must be a scalar: " + entry.getKey());
            result.put(
                    entry.getKey(),
                    value instanceof Boolean flag ? (flag ? "on" : "off") : value.toString());
        }
        return java.util.Collections.unmodifiableMap(result);
    }
}
