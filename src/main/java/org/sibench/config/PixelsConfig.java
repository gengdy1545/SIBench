package org.sibench.config;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

/**
 * Pixels engine settings for CDC preparation, baseline preparation and experiments. The property files
 * hold overrides of the pinned upstream defaults. Only managed endpoints/state and unsupported
 * capture semantics are restricted; JVM and LOAD options keep their native names and values.
 */
public final class PixelsConfig {
    private PixelsConfig() {}

    public static final Map<String, String> SERVICE_PORTS = Map.of(
            "etcd.port", "etcd", "metadata.server.port", "metadata", "trans.server.port", "trans",
            "retina.server.port", "retina", "node.server.port", "node", "query.schedule.server.port", "query",
            "index.server.port", "index", "scaling.metrics.server.port", "scaling", "worker.coordinate.server.port", "worker");

    private static final Set<String> OPTIONS = Set.of("build_directory", "pixels_host", "jvm", "load", "source",
            "properties", "sink_properties", "data_storage");
    public static final Set<String> JVM_ROLES = Set.of("coordinator", "retina", "sink", "load", "setup");
    public static final Set<String> COS_ENV = Set.of("sibench.cos.access.key.env", "sibench.cos.secret.key.env",
            "sibench.cos.session.token.env");
    /** These values are required by the supported index/visibility contract, not tuning defaults. */
    public static final Map<String, String> REQUIRED = Map.of("retina.enable", "true", "index.server.enabled", "true",
            "enabled.single.point.index.schemes", "rocksdb", "enabled.main.index.scheme", "sqlite",
            "retina.storage.gc.enabled", "false", "retina.upsert-mode.enabled", "false");
    private static final Set<String> PIXELS_OWNED = Set.of("pixels.var.dir", "etcd.hosts", "metadata.db.url",
            "metadata.server.host", "trans.server.host", "retina.server.host", "node.server.host", "index.server.host",
            "query.schedule.server.host", "worker.coordinate.server.host", "scaling.metrics.server.host",
            "index.rocksdb.data.path", "index.sqlite.path", "index.mapdb.path", "index.base.location",
            "cache.base.location", "index.rocksdb.stats.path", "retina.buffer.object.storage.folder",
            "retina.offload.checkpoint.dir", "retina.recovery.checkpoint.dir", "retina.storage.gc.journal.dir",
            "retina.tile.visibility.capacity");
    private static final Set<String> SINK_OVERRIDES = Set.of("sink.monitor.enable", "sink.monitor.report.enable",
            "sink.monitor.freshness.level", "sink.retina.log.queue", "sink.datasource.rate.limit", "sink.retina.client",
            "sink.retina.trans.limit", "sink.datasource.decode.threads", "sink.timeout.ms", "sink.flush.batch.size",
            "sink.flush.interval.ms", "sink.commit.method", "sink.commit.batch.size", "sink.commit.batch.worker",
            "sink.commit.batch.delay", "sink.trans.batch.size", "sink.proto.maxRecords", "debezium.tombstones.on.delete", "debezium.max.batch.size",
            "debezium.max.queue.size", "debezium.max.queue.size.in.bytes", "debezium.poll.interval.ms",
            "debezium.offset.flush.interval.ms", "debezium.offset.flush.timeout.ms", "sink.max.retries",
            "transaction.timeout", "sink.monitor.port", "sink.monitor.report.interval", "sink.retina.rpc.limit",
            "sink.datasource.rate.limit.type", "sink.monitor.freshness.interval", "sink.monitor.freshness.embed.warmup",
            "sink.monitor.freshness.embed.delay", "sink.monitor.freshness.verbose", "sink.query.parallel");

    static Map<String, Object> read(Path directory, Map<String, Object> settings) throws IOException {
        var required = new LinkedHashMap<>(settings);
        required.remove("data_storage");
        var keys = new java.util.HashSet<>(OPTIONS);
        keys.remove("data_storage");
        SibenchConfig.keys(required, keys, "pixels");
        String host = string(settings, "pixels_host");
        require(host.equals("local") || host.matches("[A-Za-z0-9.-]+:[1-9][0-9]{0,4}"),
                "pixels_host must be local or HOST:PORT");
        require(host.equals("local") || Integer.parseInt(host.substring(host.lastIndexOf(':') + 1)) <= 65535,
                "Invalid Pixels host port");
        SibenchConfig.keys(object(settings, "jvm"), JVM_ROLES, "Pixels JVM config files");
        loadOptions(object(settings, "load"));
        sourceSettings(object(settings, "source"));
        var result = new LinkedHashMap<>(settings);
        if (settings.containsKey("data_storage")) {
            String location = string(settings, "data_storage");
            storageUri(location);
        }
        result.put("properties", pixelsProperties(properties(directory.resolve(string(settings, "properties")))));
        result.put("jvm", jvmFiles(directory, object(settings, "jvm"), JVM_ROLES));
        result.put("sink_properties", sinkProperties(properties(directory.resolve(string(settings, "sink_properties")))));
        return result;
    }

    static Map<String,Object> readSource(Path directory,Map<String,Object> settings)throws IOException {
        for(String key:settings.keySet())require(OPTIONS.contains(key),"Unknown pixels engine option: "+key);
        var source=object(settings,"source");sourceSettings(source);
        return Map.of("build_directory",string(settings,"build_directory"),"source",source,
                "jvm",jvmFiles(directory,object(settings,"jvm"),Set.of("sink")),
                "sink_properties",sinkProperties(properties(directory.resolve(string(settings,"sink_properties")))));
    }

    private static Map<String, Object> jvmFiles(Path directory, Map<String, Object> files, Set<String> roles) throws IOException {
        var result = new LinkedHashMap<String, Object>();
        for (String role : roles) {
            var options = new java.util.ArrayList<String>();
            for (String line : Files.readAllLines(directory.resolve(string(files, role))))
                if (!line.isBlank() && !line.stripLeading().startsWith("#"))
                    options.addAll(List.of(line.strip().split("\\s+")));
            result.put(role, jvmOptions(options));
        }
        return result;
    }

    /** Native JVM options, passed without rewriting heaps, collectors or system properties. */
    public static List<String> jvmOptions(Object value) {
        require(value instanceof List<?>, "Pixels JVM options must be a list");
        var options = new java.util.ArrayList<String>();
        var single = new java.util.HashSet<String>();
        for (Object item : (List<?>) value) {
            require(item instanceof String, "Invalid JVM option");
            String option = (String) item;
            require(option.startsWith("-") && !option.matches(".*\\s.*") && !option.startsWith("@")
                    && !Set.of("-cp", "-classpath", "--class-path", "-jar", "-m", "--module").contains(option)
                    && !option.startsWith("--class-path=") && !option.startsWith("--module=")
                    && !option.startsWith("-Dsibench.")
                    && !Set.of("-Doperation", "-Drole", "-Djava.class.path").contains(option.split("=", 2)[0]),
                    "JVM option changes the managed entry point or contains whitespace: " + option);
            String key = option.startsWith("-Xmx") ? "-Xmx" : option.startsWith("-Xms") ? "-Xms"
                    : option.startsWith("-D") ? option.split("=", 2)[0] : option;
            require(single.add(key), "Duplicate JVM option: " + key);
            options.add(option);
        }
        return List.copyOf(options);
    }

    /** The pinned LOAD CLI's names; schema, table and converted origin belong to the input binding. */
    public static Map<String, String> loadOptions(Map<String, Object> load) {
        SibenchConfig.keys(load, Set.of("row_num", "consumer_thread_num", "encoding_level", "nulls_padding"), "Pixels LOAD");
        var options = new LinkedHashMap<String, String>();
        for (String key : List.of("row_num", "consumer_thread_num")) {
            long value = positive(load, key);
            require(value <= Integer.MAX_VALUE, "Pixels LOAD integer overflow: " + key);
            options.put(key, Long.toString(value));
        }
        String encoding = load.get("encoding_level").toString(), padding = load.get("nulls_padding").toString();
        require(Set.of("0", "1", "2").contains(encoding), "Invalid Pixels encoding_level");
        require(Set.of("true", "false").contains(padding), "Invalid Pixels nulls_padding");
        options.put("encoding_level", encoding); options.put("nulls_padding", padding);
        return options;
    }

    public static java.net.URI storageUri(String location) {
        var uri = java.net.URI.create(location);
        require("cos".equals(uri.getScheme()) || "file".equals(uri.getScheme()), "Pixels baseline storage supports file:// and cos://");
        require(uri.getQuery() == null && uri.getFragment() == null && uri.getUserInfo() == null && uri.getPort() == -1
                && uri.getRawPath() != null && uri.getRawPath().equals(uri.getPath()) && uri.getPath().matches("/[A-Za-z0-9_-]+(/[A-Za-z0-9_.-]+)*")
                && !List.of(uri.getPath().split("/")).contains("..") && !List.of(uri.getPath().split("/")).contains("."),
                "Invalid Pixels storage path: " + location);
        require(uri.getScheme().equals("file") ? uri.getRawAuthority() == null
                : uri.getHost() != null && uri.getHost().matches("[a-z0-9.-]+"), "Invalid Pixels storage authority");
        return uri;
    }

    /** Connection identity comes from native Pixels properties, independently of artifact publication. */
    public static Map<String, String> storageIdentity(Map<String, Object> settings) {
        var uri = storageUri(string(settings, "data_storage"));
        if (uri.getScheme().equals("file")) return Map.of("scheme", "file");
        var properties = object(settings, "properties");
        String endpoint = string(properties, "cos.endpoint"), region = string(properties, "cos.region");
        var address = java.net.URI.create(endpoint);
        require(Set.of("http", "https").contains(address.getScheme()) && address.getHost() != null && address.getUserInfo() == null,
                "Invalid native cos.endpoint");
        return Map.of("endpoint", endpoint, "region", region, "bucket", uri.getHost());
    }

    private static void sourceSettings(Map<String,Object> source) {
        var required = new LinkedHashMap<>(source);
        required.remove("input_directory");
        SibenchConfig.keys(required, Set.of("settings"), "pixels source");
        if (source.containsKey("input_directory")) {
            Path path = Path.of(string(source, "input_directory"));
            require(path.isAbsolute() && path.normalize().equals(path) && path.getParent() != null,
                    "Pixels source input_directory must be an absolute canonical directory");
        }
        var postgres = SibenchConfig.postgresSettings(object(source, "settings"));
        for (String key : Set.of("wal_level", "max_wal_senders", "max_replication_slots"))
            require(!postgres.containsKey(key), "Source PostgreSQL logical replication setting is generator-owned: " + key);
    }

    /** Pixels overrides; fixed service ports are allowed, while locations come from the run layout. */
    public static Map<String, String> pixelsProperties(Map<String, String> overrides) {
        var ports = new java.util.HashSet<Integer>();
        for (String key : overrides.keySet()) {
            if (REQUIRED.containsKey(key)) require(REQUIRED.get(key).equals(overrides.get(key)),
                    "Unsupported Pixels capture semantics: " + key + " must be " + REQUIRED.get(key));
            if (COS_ENV.contains(key)) require(overrides.get(key).matches("[A-Za-z_][A-Za-z0-9_]*"), "Invalid credential environment name: " + key);
            if (Set.of("cos.access.key", "cos.secret.key").contains(key)) require(overrides.get(key).isEmpty(),
                    "Use sibench.cos.*.env; credential values cannot enter run snapshots: " + key);
            if (SERVICE_PORTS.containsKey(key)) {
                String value = overrides.get(key);
                require(value.matches("[1-9][0-9]{0,4}") && Integer.parseInt(value) <= 65535, "Invalid Pixels service port: " + key);
                require(ports.add(Integer.parseInt(value)), "Duplicate Pixels service port: " + value);
            } else require(!PIXELS_OWNED.contains(key),
                    "Pixels property is assigned by the generator: " + key);
            require(overrides.get(key).indexOf('\n') < 0 && overrides.get(key).indexOf('\r') < 0,
                    "Multiline Pixels property: " + key);
        }
        return overrides;
    }

    public static Map<String, String> sinkProperties(Map<String, String> overrides) {
        for (String key : overrides.keySet()) {
            require(SINK_OVERRIDES.contains(key), "Unsupported or generator-owned pixels-sink property: " + key);
            require(!key.equals("sink.monitor.freshness.level") || Set.of("none", "embed").contains(overrides.get(key)),
                    "Supported sink freshness levels are none and embed; embed requires pixels_experiment.freshness");
            require(!key.equals("sink.proto.maxRecords") || Integer.parseInt(overrides.get(key)) > 0,
                    "sink.proto.maxRecords must be a positive transaction count");
            require(overrides.get(key).indexOf('\n') < 0 && overrides.get(key).indexOf('\r') < 0,
                    "Multiline pixels-sink property: " + key);
        }
        return overrides;
    }

    /** Values have already been decoded by Properties.load; escape them once when writing. */
    public static String propertyValue(String value) {
        String escaped = value.replace("\\", "\\\\").replace("\t", "\\t").replace("\f", "\\f");
        return escaped.startsWith(" ") ? "\\" + escaped : escaped;
    }

    /** Reads a properties file in key order; duplicate keys are rejected rather than silently replaced. */
    public static Map<String, String> properties(Path file) throws IOException {
        var result = new TreeMap<String, String>();
        var duplicates = new Properties() {
            @Override public synchronized Object put(Object key, Object value) {
                require(result.put((String) key, (String) value) == null, "Duplicate property " + key + " in " + file);
                return null;
            }
        };
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            duplicates.load(reader);
        }
        return java.util.Collections.unmodifiableMap(result);
    }
}
