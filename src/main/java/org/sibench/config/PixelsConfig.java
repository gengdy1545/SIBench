package org.sibench.config;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

/**
 * Pixels engine settings for CDC preparation, baseline preparation and experiments. The property files
 * hold overrides of the pinned upstream defaults, including optional fixed service ports. Hosts, run
 * directories and switches that define the produced artifacts' semantics belong to SIBench and are rejected here.
 */
public final class PixelsConfig {
    private PixelsConfig() {}

    public static final Map<String, String> SERVICE_PORTS = Map.of(
            "etcd.port", "etcd", "metadata.server.port", "metadata", "trans.server.port", "trans",
            "retina.server.port", "retina", "node.server.port", "node", "query.schedule.server.port", "query",
            "index.server.port", "index", "scaling.metrics.server.port", "scaling", "worker.coordinate.server.port", "worker");

    private static final Set<String> OPTIONS = Set.of("build_directory", "pixels_host", "memory", "load", "source",
            "properties", "sink_properties", "data_storage");
    private static final String HEAP = "[1-9][0-9]*[mg]";
    private static final Set<String> PIXELS_OWNED = Set.of("pixels.var.dir", "etcd.hosts", "retina.enable",
            "index.server.enabled", "enabled.single.point.index.schemes", "enabled.main.index.scheme",
            "retina.storage.gc.enabled", "retina.upsert-mode.enabled", "retina.tile.visibility.capacity");
    private static final Set<String> SINK_OVERRIDES = Set.of("sink.monitor.enable", "sink.monitor.report.enable",
            "sink.monitor.freshness.level", "sink.retina.log.queue", "sink.datasource.rate.limit", "sink.retina.client",
            "sink.retina.trans.limit", "sink.datasource.decode.threads", "sink.timeout.ms", "sink.flush.batch.size",
            "sink.flush.interval.ms", "sink.commit.method", "sink.commit.batch.size", "sink.commit.batch.worker",
            "sink.commit.batch.delay", "sink.trans.batch.size", "sink.proto.maxRecords", "debezium.tombstones.on.delete", "debezium.max.batch.size",
            "debezium.max.queue.size", "debezium.max.queue.size.in.bytes", "debezium.poll.interval.ms");

    static Map<String, Object> read(Path directory, Map<String, Object> settings, Map<String, Object> runtime) throws IOException {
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
        var memory = object(settings, "memory");
        SibenchConfig.keys(memory, Set.of("coordinator_heap", "retina_heap", "sink_heap"), "pixels memory");
        for (String key : memory.keySet()) require(string(memory, key).matches(HEAP), "Invalid JVM heap: " + key);
        var load = object(settings, "load");
        SibenchConfig.keys(load, Set.of("rows_per_file", "threads"), "pixels load");
        positive(load, "rows_per_file");
        require(positive(load, "threads") <= 256, "Pixels load threads exceeds 256");
        sourceSettings(object(settings, "source"));
        var result = new LinkedHashMap<>(settings);
        if (settings.containsKey("data_storage")) {
            String location = string(settings, "data_storage");
            require(ObjectStore.uri(location).getScheme().equals("cos"), "Pixels data storage currently requires cos://; AWS S3 is not integrated");
            var profile = ObjectStore.configuration(runtime, location);
            String prefix = string(profile, "prefix");
            require(prefix.matches("[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*"), "Invalid Pixels COS prefix");
            require(string(profile, "addressing").equals("virtual_hosted"), "Pixels COS requires virtual-hosted addressing");
            result.put("data_storage", Map.of("profile", profile, "prefix", prefix));
        }
        result.put("properties", pixelsProperties(properties(directory.resolve(string(settings, "properties")))));
        result.put("sink_properties", sinkProperties(properties(directory.resolve(string(settings, "sink_properties")))));
        return result;
    }

    static Map<String,Object> readSource(Path directory,Map<String,Object> settings)throws IOException {
        for(String key:settings.keySet())require(OPTIONS.contains(key),"Unknown pixels engine option: "+key);
        var source=object(settings,"source");sourceSettings(source);
        String heap=string(object(settings,"memory"),"sink_heap");
        require(heap.matches(HEAP),"Invalid JVM heap: sink_heap");
        return Map.of("build_directory",string(settings,"build_directory"),"source",source,
                "memory",Map.of("sink_heap",heap),
                "sink_properties",sinkProperties(properties(directory.resolve(string(settings,"sink_properties")))));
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
            require(!key.startsWith("cos.") && !key.startsWith("sibench.cos."), "COS settings belong to data_storage: " + key);
            if (SERVICE_PORTS.containsKey(key)) {
                String value = overrides.get(key);
                require(value.matches("[1-9][0-9]{0,4}") && Integer.parseInt(value) <= 65535, "Invalid Pixels service port: " + key);
                require(ports.add(Integer.parseInt(value)), "Duplicate Pixels service port: " + value);
            } else require(!PIXELS_OWNED.contains(key) && !key.matches(".*\\.(host|hosts|port|dir|path|location|folder|url)"),
                    "Pixels property is assigned by the generator: " + key);
            require(overrides.get(key).indexOf('\n') < 0 && overrides.get(key).indexOf('\r') < 0,
                    "Multiline Pixels property: " + key);
        }
        return overrides;
    }

    public static Map<String, String> sinkProperties(Map<String, String> overrides) {
        for (String key : overrides.keySet()) {
            require(SINK_OVERRIDES.contains(key), "Unsupported or generator-owned pixels-sink property: " + key);
            require(!key.equals("sink.monitor.freshness.level") || overrides.get(key).equals("none"),
                    "Sink freshness is enabled only by pixels_experiment.freshness");
            require(!key.equals("sink.proto.maxRecords") || Integer.parseInt(overrides.get(key)) > 0,
                    "sink.proto.maxRecords must be a positive transaction count");
            require(overrides.get(key).indexOf('\n') < 0 && overrides.get(key).indexOf('\r') < 0,
                    "Multiline pixels-sink property: " + key);
        }
        return overrides;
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
