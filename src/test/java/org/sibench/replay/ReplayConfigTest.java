package org.sibench.replay;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.object;
import static org.sibench.config.ConfigValues.parse;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.Test;

public class ReplayConfigTest {
    private static final String TEMPLATE =
            """
            schema_version: 1
            purpose: sibench
            target:
              secondary_indexes: {enabled: false}
              service: {endpoint: 'test-host:50599', value: row_id}
            replay:
              client_count: 64
              max_in_flight: 4096
              write_batch_operations: 64
              write_batch_bytes: 1048576
              request_timeout_seconds: 600
            """;

    @Test
    public void baselineAdmissionDefaultsToWorkloadAndMustFitAnEntireBatch() throws Exception {
        var ordinary = ReplayConfig.from(parse(TEMPLATE));
        assertEquals(ordinary.maxInFlight(), ordinary.forBaseline().maxInFlight());
        var template =
                TEMPLATE.replace(
                        "max_in_flight: 4096", "max_in_flight: 4096\n  baseline_max_in_flight: %d");
        var separate = ReplayConfig.from(parse(template.formatted(8192)));
        assertEquals(4096, separate.maxInFlight());
        assertEquals(8192, separate.forBaseline().maxInFlight());
        assertEquals(8192, separate.describe().get("baseline_max_in_flight"));
        assertThrows(
                IllegalArgumentException.class,
                () -> ReplayConfig.from(parse(template.formatted(63))));
    }

    @Test
    public void validatesProfilesAndComputesOverflowCheckedBudget() throws Exception {
        String template = TEMPLATE;
        var simple = ReplayConfig.from(parse(template));
        assertFalse(simple.secondaryIndexes());
        var withSecondary = parse(template);
        var target = object(withSecondary, "target");
        target.put("secondary_indexes", Map.of("enabled", true));
        withSecondary.put("target", target);
        assertTrue(ReplayConfig.from(withSecondary).secondaryIndexes());
        assertEquals(
                org.sibench.adapters.ValueKind.ROW_ID,
                org.sibench.replay.ServiceTarget.of(parse(template)).value());
        assertEquals(
                org.sibench.adapters.ValueKind.LOCATOR,
                org.sibench.replay.ServiceTarget.of(
                                parse(template.replace("value: row_id", "value: locator")))
                        .value());
        assertEquals(64, simple.clientCount());
        assertEquals(4096, simple.maxInFlight());
        assertEquals(600, simple.requestTimeoutSeconds());
        // An omitted dispatch setting would otherwise replay with a different client count or
        // timeout.
        for (String key :
                java.util.List.of(
                        "client_count",
                        "max_in_flight",
                        "request_timeout_seconds",
                        "write_batch_operations",
                        "write_batch_bytes")) {
            var omitted = parse(template);
            var replay = object(omitted, "replay");
            replay.remove(key);
            omitted.put("replay", replay);
            assertTrue(
                    key,
                    assertThrows(IllegalArgumentException.class, () -> ReplayConfig.from(omitted))
                            .getMessage()
                            .contains(key));
        }
        assertEquals(64, simple.writeBatchOperations());
        assertEquals(1048576, simple.writeBatchBytes());
        for (String invalid : new String[] {"0", "4097", "\"64\""})
            assertThrows(
                    invalid,
                    IllegalArgumentException.class,
                    () ->
                            ReplayConfig.from(
                                    parse(
                                            template.replace(
                                                    "write_batch_operations: 64",
                                                    "write_batch_operations: " + invalid))));
        for (int invalid : new int[] {0, -1, 33554433})
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ReplayConfig.from(
                                    parse(
                                            template.replace(
                                                    "write_batch_bytes: 1048576",
                                                    "write_batch_bytes: " + invalid))));
        // Complete batches are assembled centrally; the cap does not depend on the client count.
        assertEquals(
                128,
                ReplayConfig.from(parse(template.replace("client_count: 64", "client_count: 128")))
                        .clientCount());
        assertEquals(0, simple.requiredOperations());
        var longDocument = parse(template);
        var replay = object(longDocument, "replay");
        replay.put("client_count", 128);
        replay.put("write_batch_operations", 32);
        replay.put(
                "trace_budget",
                Map.of(
                        "duration_seconds",
                        1800,
                        "planned_operations_per_second",
                        300000,
                        "warmup_operations",
                        18000000,
                        "reserve_percent",
                        20));
        longDocument.put("replay", replay);
        var longRun = ReplayConfig.from(longDocument);
        assertEquals(666000000, longRun.requiredOperations());
        assertEquals(128, longRun.clientCount());
        assertEquals(
                2,
                new ReplayConfig(false, 1, 1, 0, 1, 1, 4096, 60, 1, 1 << 20, Optional.empty())
                        .requiredOperations());
        assertEquals(
                120,
                new ReplayConfig(false, 1, 100, 0, 20, 1, 4096, 60, 1, 1 << 20, Optional.empty())
                        .requiredOperations());
        assertThrows(
                ArithmeticException.class,
                () ->
                        new ReplayConfig(
                                true,
                                Long.MAX_VALUE,
                                2,
                                0,
                                0,
                                1,
                                4096,
                                60,
                                1,
                                1 << 20,
                                Optional.empty()));
        assertThrows(
                ArithmeticException.class,
                () ->
                        new ReplayConfig(
                                true,
                                1,
                                Long.MAX_VALUE,
                                0,
                                100,
                                1,
                                4096,
                                60,
                                1,
                                1 << 20,
                                Optional.empty()));
    }

    @Test
    public void runtimeLimitIsExplicitSeparateFromSupplyAndRejectsExcludedWarmup()
            throws Exception {
        assertTrue(ReplayConfig.from(parse(TEMPLATE)).workloadLimit().isEmpty());
        String timed =
                TEMPLATE
                        + "  workload_limit: {duration_seconds: 1800, drain_timeout_seconds: 600}\n";
        var config = ReplayConfig.from(parse(timed));
        assertEquals(1800, config.workloadLimit().orElseThrow().durationSeconds());
        assertEquals(600, config.workloadLimit().orElseThrow().drainTimeoutSeconds());
        assertEquals(0, config.requiredOperations());
        for (String invalid :
                List.of(
                        timed.replace("duration_seconds: 1800", "duration_seconds: 0"),
                        timed.replace("drain_timeout_seconds: 600", "drain_timeout_seconds: 86401"),
                        timed.replace(", drain_timeout_seconds: 600", ""),
                        timed
                                + "  trace_budget: {duration_seconds: 2, planned_operations_per_second: 3, warmup_operations: 1, reserve_percent: 0}\n"))
            assertThrows(IllegalArgumentException.class, () -> ReplayConfig.from(parse(invalid)));
    }

    @Test
    public void rejectsUnknownOptionsAndInvalidDispatchValues() throws Exception {
        String text = TEMPLATE;
        for (String invalid :
                new String[] {
                    text.replace("target:", "target:\n  unknown: true"),
                    text.replace("replay:", "replay:\n  unknown: true"),
                    text.replace("enabled: false", "enabled: 'false'"),
                    text.replace("client_count: 64", "client_count: 0"),
                    text.replace("max_in_flight: 4096", "max_in_flight: 0"),
                    text.replace("request_timeout_seconds: 600", "request_timeout_seconds: 86401")
                }) {
            assertNotEquals("The invalid fixture must change the template", text, invalid);
            assertThrows(IllegalArgumentException.class, () -> ReplayConfig.from(parse(invalid)));
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ReplayConfig(
                                true, 0, 300000, 0, 0, 1, 4096, 60, 1, 1 << 20, Optional.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ReplayConfig(
                                true, 1, 1, -1, 0, 1, 4096, 60, 1, 1 << 20, Optional.empty()));
    }
}
