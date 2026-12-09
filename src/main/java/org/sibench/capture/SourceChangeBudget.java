package org.sibench.capture;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;

/**
 * Bounds a source run by the committed business changes CDC has actually captured.
 *
 * <p>The configured operation rate estimates supply; only the later Trace export verifies the
 * operation target. The client finishes in-flight business calls after observing the stop file.
 */
final class SourceChangeBudget {
    /**
     * Rates are configured per 1000 changes so a measured coefficient stays exact in integer
     * config.
     */
    private static final long SCALE = 1000;

    private final long bound;
    private final Path stop;
    private boolean signalled;

    private SourceChangeBudget(long bound, Path stop) {
        this.bound = bound;
        this.stop = stop;
    }

    static void validate(Map<String, Object> nativeConfig) {
        var budget = object(nativeConfig, "source_budget");
        allowKeys(budget, Set.of("margin_percent", "operations_per_1000_changes"), "source budget");
        require(
                integer(budget, "margin_percent") >= 0 && integer(budget, "margin_percent") <= 1000,
                "Invalid source budget margin");
        var rates = object(budget, "operations_per_1000_changes");
        require(!rates.isEmpty(), "Configure at least one calibrated workload rate");
        for (String workload : rates.keySet()) {
            require(
                    Set.of("tp", "xp").contains(workload),
                    "Unknown source budget workload: " + workload);
            positive(rates, workload);
        }
    }

    /**
     * A zero target leaves the upstream run under its configured duration and writes no stop file.
     */
    static SourceChangeBudget of(
            Map<String, Object> nativeConfig, String workload, long targetOperations, Path stop) {
        if (targetOperations == 0) return new SourceChangeBudget(0, null);
        var budget = object(nativeConfig, "source_budget");
        var rates = object(budget, "operations_per_1000_changes");
        require(
                rates.containsKey(workload),
                "Calibrate native.source_budget.operations_per_1000_changes."
                        + workload
                        + " against an independent "
                        + workload
                        + " run before generating its Trace");
        long rate = positive(rates, workload);
        long numerator =
                Math.multiplyExact(
                        Math.multiplyExact(targetOperations, SCALE),
                        100 + integer(budget, "margin_percent"));
        long denominator = Math.multiplyExact(rate, 100L);
        return new SourceChangeBudget(
                Math.addExact(numerator - 1, denominator) / denominator, stop);
    }

    boolean enabled() {
        return bound > 0;
    }

    Path stop() {
        return stop;
    }

    long bound() {
        return bound;
    }

    /**
     * Polling and in-flight calls can overshoot the bound; their committed changes are retained.
     */
    void observe(CdcInput.Counts counts) throws IOException {
        if (!enabled() || signalled || counts.businessChanges() < bound) return;
        Files.writeString(
                stop,
                "Source change budget reached; stop at a complete business call\n",
                StandardOpenOption.CREATE_NEW);
        signalled = true;
    }

    /** A bounded source must have reached its stop condition before publication. */
    Map<String, Object> accounting(CdcInput.Counts counts) {
        require(
                !enabled() || signalled,
                "HyBench stopped before its source change budget: "
                        + counts.businessChanges()
                        + " / "
                        + bound
                        + " business changes");
        return Map.of("budget_changes", bound, "stopped_on_budget", signalled);
    }
}
