package org.sibench.adapters;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Properties shared by the local and cloud RocksDB bindings. */
final class RocksDbStatistics {
    private RocksDbStatistics() {}

    private static final List<String> PROPERTIES =
            List.of(
                    "rocksdb.estimate-num-keys",
                    "rocksdb.total-sst-files-size",
                    "rocksdb.live-sst-files-size",
                    "rocksdb.estimate-pending-compaction-bytes",
                    "rocksdb.num-running-compactions",
                    "rocksdb.num-running-flushes",
                    "rocksdb.num-immutable-mem-table",
                    "rocksdb.num-files-at-level0",
                    "rocksdb.is-write-stopped",
                    "rocksdb.actual-delayed-write-rate",
                    "rocksdb.stats");

    static Map<String, String> read(Function<String, String> property) {
        var values = new LinkedHashMap<String, String>();
        for (String name : PROPERTIES) values.put(name, property.apply(name));
        return values;
    }
}
