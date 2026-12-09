package org.sibench.capture;

import static org.junit.Assert.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** The source stops on captured changes, so the bound, the signal and the accounting must agree. */
public class SourceChangeBudgetTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static Map<String, Object> config(Object margin, Map<String, Object> rates) {
        var budget = new LinkedHashMap<String, Object>();
        budget.put("margin_percent", margin);
        budget.put("operations_per_1000_changes", new LinkedHashMap<>(rates));
        return new LinkedHashMap<>(Map.of("source_budget", budget));
    }

    private static CdcInput.Counts changes(long businessChanges) {
        return new CdcInput.Counts(businessChanges, businessChanges, businessChanges, 0);
    }

    private Path stop() throws Exception {
        return temporary.newFolder().toPath().resolve("budget.stop");
    }

    @Test
    public void targetAndMarginRoundUpToWholeChanges() throws Exception {
        var native_ = config(10, Map.of("tp", 1354));
        // 1,000,000 operations at 1.354 per change, plus a 10% supply margin.
        assertEquals(812408, SourceChangeBudget.of(native_, "tp", 1_000_000, stop()).bound());
        assertEquals(
                1000,
                SourceChangeBudget.of(config(0, Map.of("tp", 1000)), "tp", 1000, stop()).bound());
        var disabled = SourceChangeBudget.of(native_, "tp", 0, stop());
        assertFalse(disabled.enabled());
        assertEquals(0, disabled.bound());
        assertNull(disabled.stop());
    }

    @Test
    public void anUncalibratedWorkloadIsRefusedRatherThanEstimated() throws Exception {
        var native_ = config(10, Map.of("tp", 1354));
        Path stop = stop();
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> SourceChangeBudget.of(native_, "xp", 1_000_000, stop));
        assertTrue(
                failure.getMessage(),
                failure.getMessage().contains("operations_per_1000_changes.xp"));
        assertThrows(
                IllegalArgumentException.class,
                () -> SourceChangeBudget.validate(config(10, Map.of("at", 10))));
        assertThrows(
                IllegalArgumentException.class,
                () -> SourceChangeBudget.validate(config(-1, Map.of("tp", 1354))));
        assertThrows(
                IllegalArgumentException.class,
                () -> SourceChangeBudget.validate(config(10, Map.of("tp", 0))));
        assertThrows(
                IllegalArgumentException.class,
                () -> SourceChangeBudget.validate(config(10, Map.of())));
        SourceChangeBudget.validate(config(10, Map.of("tp", 1354, "xp", 1721)));
    }

    @Test
    public void theStopFileAppearsOnceTheCapturedChangesReachTheBound() throws Exception {
        Path stop = stop();
        // 1000 operations at 1.0 per change without margin: a 1000-change bound.
        var budget = SourceChangeBudget.of(config(0, Map.of("tp", 1000)), "tp", 1000, stop);
        assertTrue(budget.enabled());
        budget.observe(changes(999));
        assertFalse(Files.exists(stop));
        budget.observe(changes(1000));
        assertTrue(Files.exists(stop));
        // Changes keep arriving from calls already in flight; the stop is written exactly once.
        budget.observe(changes(1400));
        var report = budget.accounting(changes(1400));
        assertEquals(1000L, report.get("budget_changes"));
        assertEquals(true, report.get("stopped_on_budget"));
    }

    @Test
    public void aBoundedRunMustReachItsStopCondition() throws Exception {
        var budget = SourceChangeBudget.of(config(0, Map.of("tp", 1000)), "tp", 1000, stop());
        budget.observe(changes(400));
        var failure =
                assertThrows(IllegalArgumentException.class, () -> budget.accounting(changes(400)));
        assertTrue(failure.getMessage(), failure.getMessage().contains("400 / 1000"));
        // A duration-controlled run has no change budget to satisfy.
        var unbounded = SourceChangeBudget.of(config(0, Map.of("tp", 1000)), "tp", 0, stop());
        var report = unbounded.accounting(changes(400));
        assertEquals(false, report.get("stopped_on_budget"));
        assertEquals(0L, report.get("budget_changes"));
    }
}
