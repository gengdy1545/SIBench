package org.sibench.replay;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.sibench.timing.RunTiming;
import org.sibench.trace.IndexCatalog;
import org.sibench.trace.IndexOperationTrace;
import org.sibench.trace.TraceManifest;

/** Verified Trace inputs shared by service execution and independent acceptance. */
public final class ReplayInput {
    private ReplayInput() {}

    /**
     * Workload preflight plus a baseline source that verifies coverage while its caller loads it.
     */
    public record Input(
            IndexOperationTrace.Source baseline,
            IndexOperationTrace.Source workload,
            Map<String, Object> preflight) {}

    public static Map<String, Object> check(Path directory, ReplayConfig config)
            throws IOException {
        directory = directory.toRealPath();
        var input = prepare(directory, config);
        var counts = checkStream(input.baseline(), config, false);
        input.preflight().put("baseline", counts);
        input.preflight().put("trace_directory", directory.toString());
        return input.preflight();
    }

    public static Input prepare(Path directory, ReplayConfig config) throws IOException {
        return prepare(directory, TraceManifest.read(directory), config);
    }

    /**
     * Checks supply before a backend is touched; baseline verification is fused with its load.
     * {@code manifest} is the document {@link TraceManifest#read} validated for {@code directory}.
     */
    public static Input prepare(
            Path directory, com.google.gson.JsonObject manifest, ReplayConfig config)
            throws IOException {
        boolean secondary = TraceManifest.secondaryIndexes(manifest);
        if (config.secondaryIndexes() && !secondary)
            throw new IOException(
                    "Trace does not provide secondary indexes; disable secondary consumption or regenerate with secondary export");
        var units = org.sibench.trace.WorkUnits.read(directory);
        if (!manifest.has("work_units_sha256")
                || !units.sha256().equals(manifest.get("work_units_sha256").getAsString()))
            throw new IOException("Source work-unit identity checksum mismatch");
        var catalog = catalog(manifest, units);
        var coverage = new Coverage("workload", catalog, units);
        var workload =
                org.sibench.trace.ProtoTrace.source(
                        directory, manifest, "workload", config.workloadLimit().isPresent());
        var counts = checkStream(tee(workload, coverage), config, true);
        coverage.finish(manifest);
        if (manifest.get("workload_operations").getAsLong() != (long) counts.get("read_operations"))
            throw new IOException("Trace record count mismatch: workload");
        if (manifest.get("last_resolved_version").getAsLong()
                != (long) counts.get("last_resolved_version"))
            throw new IOException("Trace resolution watermark mismatch");
        var report = report(config, null, counts);
        report.put(
                "secondary_index_coverage", manifest.get("secondary_index_coverage").getAsString());
        report.put("status", "workload_integrity_and_supply_valid");
        IndexOperationTrace.Source baseline =
                consumer -> {
                    report.remove("baseline");
                    report.put("status", "workload_integrity_and_supply_valid");
                    var baselineCoverage = new Coverage("baseline", catalog, null);
                    long records =
                            tee(
                                            org.sibench.trace.ProtoTrace.source(
                                                    directory, manifest, "baseline"),
                                            baselineCoverage)
                                    .read(consumer);
                    baselineCoverage.finish(manifest);
                    if (manifest.get("baseline_operations").getAsLong() != records)
                        throw new IOException("Trace record count mismatch: baseline");
                    report.put("baseline", Map.of("read_operations", records));
                    report.put("status", "trace_integrity_and_supply_valid");
                    return records;
                };
        return new Input(baseline, workload, report);
    }

    /**
     * Validates source catalog membership and source-request binding, plus complete baseline
     * maintenance units, during the supply check. Workload writes are final singleton entries.
     */
    private static final class Coverage implements IndexOperationTrace.Consumer {
        private final String name;
        private final Map<Integer, java.util.Set<Integer>> catalog;
        private final org.sibench.trace.WorkUnits.Catalog units;
        private final java.util.Set<Integer> seen = new java.util.HashSet<>();
        private final java.util.Set<Integer> loadedTables = new java.util.HashSet<>();
        private IndexOperationTrace.Operation primary, previous;
        private int position;
        private long rows;

        Coverage(
                String name,
                Map<Integer, java.util.Set<Integer>> catalog,
                org.sibench.trace.WorkUnits.Catalog units) {
            this.name = name;
            this.catalog = catalog;
            this.units = units;
        }

        @Override
        public void accept(IndexOperationTrace.Operation operation) throws IOException {
            if (name.equals("baseline")
                    && (operation.kind() != IndexOperationTrace.INSERT || operation.version() != 0))
                throw new IOException("Baseline requires version-zero Inserts");
            if (!IndexOperationTrace.isControl(operation) && name.equals("workload")) {
                long start = units.firstEvent(operation.workUnitId());
                long next = units.firstEvent(operation.workUnitId() + 1);
                if (start < 0
                        || operation.sourceEvent() < start
                        || next >= 0 && operation.sourceEvent() >= next)
                    throw new IOException("Operation not bound to its source SQL request");
            }
            // ProtoTrace decodes each read group whole from one record, and baseline holds only
            // Inserts.
            if (operation.kind() == IndexOperationTrace.SEARCH) {
                if (!catalog.getOrDefault(operation.table(), java.util.Set.of())
                        .contains(operation.index()))
                    throw new IOException("Search outside source catalog");
                return;
            }
            if (IndexOperationTrace.isControl(operation)) return;
            // Workload writes are final singleton entries; ReplayProjection.validateMutation
            // enforces it.
            if (name.equals("workload")) {
                if (!catalog.getOrDefault(operation.table(), java.util.Set.of())
                        .contains(operation.index()))
                    throw new IOException("Write outside source catalog");
                return;
            }
            if (operation.expansionSize() < 1)
                throw new IOException("Current index write missing complete maintenance unit");
            if (operation.expansionPosition() == 0) {
                if (primary != null) throw new IOException("Truncated index maintenance unit");
                if (operation.index() != 0)
                    throw new IOException("Maintenance unit missing primary");
                seen.clear();
                primary = operation;
                previous = null;
                position = 0;
                if (name.equals("baseline")) {
                    if (operation.workUnitId() != 1 + rows++ / IndexOperationTrace.BLOCK_RECORDS)
                        throw new IOException("Invalid baseline source-row work-unit assignment");
                    loadedTables.add(operation.table());
                }
            }
            if (primary == null
                    || operation.table() != primary.table()
                    || !operation.key().equals(primary.key())
                    || operation.expansionSize() != primary.expansionSize()
                    || operation.expansionPosition() != position++
                    || operation.rowId() != primary.rowId()
                    || operation.version() != primary.version()
                    || operation.transactionId() != primary.transactionId()
                    || operation.mutationOrdinal() != primary.mutationOrdinal()
                    || operation.workUnitId() != primary.workUnitId()
                    || operation.sourceEvent() != primary.sourceEvent()
                    || operation.flags() != primary.flags()
                    || (operation.index() == 0 && operation.indexedValue() != null)
                    || (operation.kind() != primary.kind()
                            && operation.kind() != IndexOperationTrace.LOGICAL_DELETE))
                throw new IOException("Invalid maintenance unit identity");
            if (operation.index() > 0
                    && operation.kind() != IndexOperationTrace.LOGICAL_DELETE
                    && (operation.file() != primary.file()
                            || operation.position() != primary.position()))
                throw new IOException("Secondary value location differs from primary");
            if (operation.kind() == IndexOperationTrace.LOGICAL_DELETE
                    && (operation.file() != 0 || operation.position() != 0))
                throw new IOException("Logical deletion has a physical location");
            if (!catalog.getOrDefault(operation.table(), java.util.Set.of())
                    .contains(operation.index()))
                throw new IOException("Write outside source catalog");
            if (previous != null) {
                var prior = previous;
                if (operation.index() < prior.index()
                        || operation.index() > prior.index() + 1
                        || (operation.index() != prior.index() && prior.kind() != primary.kind())
                        || (operation.index() == prior.index()
                                && (prior.kind() != IndexOperationTrace.LOGICAL_DELETE
                                        || operation.kind() != IndexOperationTrace.UPSERT
                                        || java.util.Objects.equals(
                                                prior.indexedValue(), operation.indexedValue()))))
                    throw new IOException("Invalid source index maintenance order");
            }
            previous = operation;
            seen.add(operation.index());
            if (operation.expansionPosition() == operation.expansionSize() - 1) {
                if (!seen.equals(catalog.get(operation.table()))
                        || operation.kind() != primary.kind())
                    throw new IOException("Partial source index maintenance is not supported");
                primary = null;
            }
        }

        void finish(com.google.gson.JsonObject manifest) throws IOException {
            if (primary != null) throw new IOException("Unfinished index maintenance unit");
            if (name.equals("baseline")) {
                var required = new java.util.HashSet<>(catalog.keySet());
                if (manifest.has("empty_baseline_tables")) {
                    var declared = manifest.get("empty_baseline_tables");
                    if (!declared.isJsonArray())
                        throw new IOException("Invalid empty baseline table declaration");
                    var names = new java.util.HashMap<String, Integer>();
                    for (var item : manifest.getAsJsonArray("index_definitions")) {
                        var definition = item.getAsJsonObject();
                        if (definition.get("index_id").getAsInt() == 0)
                            names.put(
                                    definition.get("table").getAsString(),
                                    definition.get("table_id").getAsInt());
                    }
                    for (var table : declared.getAsJsonArray()) {
                        if (!table.isJsonPrimitive()
                                || !table.getAsJsonPrimitive().isString()
                                || !required.remove(names.get(table.getAsString())))
                            throw new IOException("Unknown or repeated empty baseline table");
                    }
                }
                if (manifest.get("baseline_rows").getAsLong() != rows
                        || !loadedTables.equals(required))
                    throw new IOException("Baseline row/table coverage mismatch");
            }
        }
    }

    private static Map<Integer, java.util.Set<Integer>> catalog(
            com.google.gson.JsonObject manifest, org.sibench.trace.WorkUnits.Catalog units)
            throws IOException {
        IndexCatalog.fromManifest(manifest);
        if (manifest.get("source_work_units").getAsLong() != units.count())
            throw new IOException("Source work-unit count mismatch");
        Map<Integer, java.util.Set<Integer>> catalog = new LinkedHashMap<>();
        for (var item : manifest.getAsJsonArray("index_definitions")) {
            var definition = item.getAsJsonObject();
            int table = definition.get("table_id").getAsInt(),
                    index = definition.get("index_id").getAsInt();
            if (index != 0
                    && manifest.get("secondary_index_coverage")
                            .getAsString()
                            .equals("primary_only")) continue;
            if (!catalog.computeIfAbsent(table, ignored -> new java.util.TreeSet<>()).add(index))
                throw new IOException("Duplicate index catalog identity");
        }
        return catalog;
    }

    /** The stream with every operation also shown to {@code also}, first. */
    private static IndexOperationTrace.Source tee(
            IndexOperationTrace.Source source, IndexOperationTrace.Consumer also) {
        return consumer ->
                source.read(
                        new IndexOperationTrace.Consumer() {
                            @Override
                            public void accept(IndexOperationTrace.Operation operation)
                                    throws IOException {
                                also.accept(operation);
                                consumer.accept(operation);
                            }

                            @Override
                            public void accept(
                                    org.sibench.adapters.proto.TraceRecord record,
                                    List<IndexOperationTrace.Operation> views)
                                    throws IOException {
                                also.accept(record, views);
                                consumer.accept(record, views);
                            }
                        });
    }

    static Map<String, Object> checkStream(
            IndexOperationTrace.Source source, ReplayConfig config, boolean runtime)
            throws IOException {
        try (var projection =
                new ReplayProjection(
                        config,
                        runtime
                                ? ReplayProjection.Phase.PREFLIGHT
                                : ReplayProjection.Phase.BASELINE,
                        ReplayTarget.immediate(operation -> {}))) {
            RunTiming.current().phase(runtime ? "preflight-workload" : "preflight-baseline");
            long records = source.read(projection);
            projection.finish();
            if (runtime) {
                projection.requireClientCoverage();
                if (projection.effectiveRequests() < config.requiredOperations())
                    throw new IOException(
                            "Insufficient single-pass trace: requires "
                                    + config.requiredOperations()
                                    + " effective workload operations, found "
                                    + projection.effectiveRequests()
                                    + "; continue native capture, trace repetition is not supported");
            }
            var counts = projection.describe();
            counts.put("read_operations", records);
            return counts;
        }
    }

    static Map<String, Object> report(
            ReplayConfig config, Map<String, Object> baseline, Map<String, Object> workload) {
        var report = new LinkedHashMap<String, Object>();
        report.put("status", "trace_integrity_and_supply_valid");
        report.put("configuration", config.describe());
        if (baseline != null) report.put("baseline", baseline);
        report.put("workload", workload);
        report.put("budget_scope", "input supply only; no rate scheduling or duration guarantee");
        report.put(
                "validation_scope",
                "canonical proto integrity and supply, source catalog,"
                        + " work-unit binding and complete maintenance units; baseline verification completes during its load");
        return report;
    }

    /**
     * Binds an index to its Trace and replay settings, from the manifest {@link TraceManifest#read}
     * validated.
     */
    public static String binding(com.google.gson.JsonObject manifest, ReplayConfig config) {
        return "workload="
                + manifest.get("workload_trace_sha256").getAsString()
                + " baseline="
                + manifest.get("baseline_trace_sha256").getAsString()
                + " secondary="
                + config.secondaryIndexes();
    }
}
