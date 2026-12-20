package org.sibench.replay;

import static org.sibench.config.ConfigValues.*;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.sibench.config.SibenchConfig;

/** Dispatch policy is independent of capture and never changes the source trace. */
public record ReplayConfig(
        boolean secondaryIndexes,
        long durationSeconds,
        long plannedOperationsPerSecond,
        long warmupOperations,
        int reservePercent,
        int clientCount,
        int maxInFlight,
        long requestTimeoutSeconds,
        int writeBatchOperations,
        int writeBatchBytes,
        Optional<WorkloadLimit> workloadLimit,
        int baselineMaxInFlight) {
    /** A runtime limit, independent of the input-supply budget. Omit for a complete replay. */
    public record WorkloadLimit(long durationSeconds, long drainTimeoutSeconds) {
        public WorkloadLimit {
            require(
                    durationSeconds > 0 && durationSeconds <= 86400,
                    "Workload duration must be between 1 and 86400 seconds");
            require(
                    drainTimeoutSeconds > 0 && drainTimeoutSeconds <= 86400,
                    "Workload drain timeout must be between 1 and 86400 seconds");
        }

        public Map<String, Object> describe() {
            return Map.of(
                    "duration_seconds",
                    durationSeconds,
                    "drain_timeout_seconds",
                    drainTimeoutSeconds);
        }
    }

    public ReplayConfig(
            boolean secondaryIndexes,
            long durationSeconds,
            long plannedOperationsPerSecond,
            long warmupOperations,
            int reservePercent,
            int clientCount,
            int maxInFlight,
            long requestTimeoutSeconds,
            int writeBatchOperations,
            int writeBatchBytes) {
        this(
                secondaryIndexes,
                durationSeconds,
                plannedOperationsPerSecond,
                warmupOperations,
                reservePercent,
                clientCount,
                maxInFlight,
                requestTimeoutSeconds,
                writeBatchOperations,
                writeBatchBytes,
                Optional.empty());
    }

    public ReplayConfig(
            boolean secondaryIndexes,
            long durationSeconds,
            long plannedOperationsPerSecond,
            long warmupOperations,
            int reservePercent,
            int clientCount,
            int maxInFlight,
            long requestTimeoutSeconds,
            int writeBatchOperations,
            int writeBatchBytes,
            Optional<WorkloadLimit> workloadLimit) {
        this(
                secondaryIndexes,
                durationSeconds,
                plannedOperationsPerSecond,
                warmupOperations,
                reservePercent,
                clientCount,
                maxInFlight,
                requestTimeoutSeconds,
                writeBatchOperations,
                writeBatchBytes,
                workloadLimit,
                maxInFlight);
    }

    /** Resolve admission once per phase, for both input validation and live dispatch. */
    ReplayConfig forBaseline() {
        if (baselineMaxInFlight == maxInFlight) return this;
        return new ReplayConfig(
                secondaryIndexes,
                durationSeconds,
                plannedOperationsPerSecond,
                warmupOperations,
                reservePercent,
                clientCount,
                baselineMaxInFlight,
                requestTimeoutSeconds,
                writeBatchOperations,
                writeBatchBytes,
                workloadLimit);
    }

    public ReplayConfig {
        require(clientCount > 0, "Client count must be positive");
        require(maxInFlight > 0, "Maximum in-flight requests must be positive");
        require(
                requestTimeoutSeconds > 0 && requestTimeoutSeconds <= 86400,
                "Request timeout must be between 1 and 86400 seconds");
        require(
                writeBatchOperations > 0 && writeBatchOperations <= maxInFlight,
                "write_batch_operations must be positive and at most max_in_flight");
        require(
                writeBatchBytes > 0
                        && writeBatchBytes <= org.sibench.adapters.IndexExecution.MAX_MESSAGE_BYTES,
                "write_batch_bytes must be positive and fit the service message limit");
        require(
                baselineMaxInFlight >= writeBatchOperations,
                "baseline_max_in_flight must admit a full write batch");
        require(durationSeconds >= 0 && plannedOperationsPerSecond >= 0, "Invalid trace budget");
        require(
                (durationSeconds == 0) == (plannedOperationsPerSecond == 0),
                "Duration and planned rate must both be specified");
        require(warmupOperations >= 0, "Warmup operations must not be negative");
        require(
                workloadLimit.isEmpty() || warmupOperations == 0,
                "Timed workloads do not exclude warmup operations");
        require(reservePercent >= 0 && reservePercent <= 100, "Reserve must be between 0 and 100");
        requiredOperations(
                durationSeconds, plannedOperationsPerSecond, warmupOperations, reservePercent);
    }

    /**
     * {@code document} comes from {@link SibenchConfig#read} or {@link SibenchConfig#of}, which
     * validated its top level.
     */
    public static ReplayConfig from(Map<String, Object> document) {
        var target = object(document, "target");
        allowKeys(target, Set.of("secondary_indexes", "service"), "replay");
        var secondary = object(target, "secondary_indexes");
        allowKeys(secondary, Set.of("enabled"), "replay");
        var replay = object(document, "replay");
        allowKeys(
                replay,
                Set.of(
                        "client_count",
                        "max_in_flight",
                        "baseline_max_in_flight",
                        "request_timeout_seconds",
                        "write_batch_operations",
                        "write_batch_bytes",
                        "trace_budget",
                        "workload_limit"),
                "replay");
        // Typed accessors below require every dispatch setting; none has a hidden default.
        long seconds = 0, rate = 0, warmup = 0;
        int reserve = 0;
        if (replay.containsKey("trace_budget")) {
            var budget = object(replay, "trace_budget");
            allowKeys(
                    budget,
                    Set.of(
                            "duration_seconds",
                            "planned_operations_per_second",
                            "warmup_operations",
                            "reserve_percent"),
                    "replay");
            seconds = positive(budget, "duration_seconds");
            rate = positive(budget, "planned_operations_per_second");
            warmup = integer(budget, "warmup_operations");
            reserve = Math.toIntExact(integer(budget, "reserve_percent"));
        }
        Optional<WorkloadLimit> limit = Optional.empty();
        if (replay.containsKey("workload_limit")) {
            var value = object(replay, "workload_limit");
            allowKeys(value, Set.of("duration_seconds", "drain_timeout_seconds"), "replay");
            limit =
                    Optional.of(
                            new WorkloadLimit(
                                    integer(value, "duration_seconds"),
                                    integer(value, "drain_timeout_seconds")));
        }
        return new ReplayConfig(
                bool(secondary, "enabled"),
                seconds,
                rate,
                warmup,
                reserve,
                Math.toIntExact(integer(replay, "client_count")),
                Math.toIntExact(integer(replay, "max_in_flight")),
                integer(replay, "request_timeout_seconds"),
                Math.toIntExact(integer(replay, "write_batch_operations")),
                Math.toIntExact(integer(replay, "write_batch_bytes")),
                limit,
                Math.toIntExact(
                        integer(
                                replay,
                                replay.containsKey("baseline_max_in_flight")
                                        ? "baseline_max_in_flight"
                                        : "max_in_flight")));
    }

    public long requiredOperations() {
        return requiredOperations(
                durationSeconds, plannedOperationsPerSecond, warmupOperations, reservePercent);
    }

    private static long requiredOperations(long seconds, long rate, long warmup, int reserve) {
        long measurement = Math.multiplyExact(seconds, rate);
        long extra = Math.multiplyExact(measurement / 100, reserve);
        extra = Math.addExact(extra, (Math.multiplyExact(measurement % 100, reserve) + 99) / 100);
        return Math.addExact(warmup, Math.addExact(measurement, extra));
    }

    public Map<String, Object> describe() {
        var report = new java.util.LinkedHashMap<String, Object>();
        report.put("strategy", "single_pass");
        workloadLimit.ifPresent(limit -> report.put("workload_limit", limit.describe()));
        report.put("secondary_indexes_enabled", secondaryIndexes);
        report.put("client_count", clientCount);
        report.put("client_routing", "sending_unit_round_robin");
        report.put("max_in_flight", maxInFlight);
        if (baselineMaxInFlight != maxInFlight)
            report.put("baseline_max_in_flight", baselineMaxInFlight);
        report.put("request_timeout_seconds", requestTimeoutSeconds);
        report.put("write_batch_operations", writeBatchOperations);
        report.put("write_batch_bytes", writeBatchBytes);
        report.put("duration_seconds", durationSeconds);
        report.put("planned_operations_per_second", plannedOperationsPerSecond);
        report.put("warmup_operations", warmupOperations);
        report.put("reserve_percent", reservePercent);
        report.put("required_effective_workload_operations", requiredOperations());
        return report;
    }
}
