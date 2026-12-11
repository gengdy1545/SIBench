package org.sibench.timing;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.util.LinkedHashMap;
import java.util.Map;

/** Cheap cumulative JVM counters and current gauges; no forced GC or heap walk. */
public final class JvmMetrics {
    private JvmMetrics() {}

    public static Map<String, Object> sample() {
        var result = new LinkedHashMap<String, Object>();
        var memory = ManagementFactory.getMemoryMXBean();
        result.put("heap_used_bytes", memory.getHeapMemoryUsage().getUsed());
        result.put("heap_committed_bytes", memory.getHeapMemoryUsage().getCommitted());
        result.put("non_heap_used_bytes", memory.getNonHeapMemoryUsage().getUsed());
        result.put("threads", ManagementFactory.getThreadMXBean().getThreadCount());
        result.put(
                "gc",
                ManagementFactory.getGarbageCollectorMXBeans().stream()
                        .map(
                                gc ->
                                        Map.of(
                                                "name",
                                                gc.getName(),
                                                "collections",
                                                gc.getCollectionCount(),
                                                "collection_millis",
                                                gc.getCollectionTime()))
                        .toList());
        result.put(
                "buffers",
                ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                        .map(
                                pool ->
                                        Map.of(
                                                "name",
                                                pool.getName(),
                                                "count",
                                                pool.getCount(),
                                                "used_bytes",
                                                pool.getMemoryUsed(),
                                                "capacity_bytes",
                                                pool.getTotalCapacity()))
                        .toList());
        return result;
    }
}
