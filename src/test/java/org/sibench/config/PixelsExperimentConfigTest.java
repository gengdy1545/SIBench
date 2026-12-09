package org.sibench.config;

import static org.junit.Assert.*;
import static org.sibench.config.ConfigValues.*;

import java.util.*;
import org.junit.Test;

public class PixelsExperimentConfigTest {
    @Test
    public void experimentTimeoutRejectsInvalidValuesAndLeavesTrinoBoundedSeparately()
            throws Exception {
        for (Object invalid : List.of(0, -1, 259201, Long.MAX_VALUE, 1.5, "172800", true)) {
            var settings = published();
            settings.put("timeout_seconds", invalid);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        }
        var settings = published();
        var trino = object(settings, "trino");
        trino.put("timeout_seconds", 86401);
        settings.put("trino", trino);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
    }

    @Test
    public void pixelsRequestBudgetIsIndependentAndRequiresUpdatesAndTrace() throws Exception {
        var settings = unbudgeted();
        settings.remove("workload_requests");
        settings.remove("max_in_flight_transactions");
        var disabled = PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings));
        assertEquals(0, integer(disabled, "workload_requests"));
        assertEquals(64, integer(disabled, "max_in_flight_transactions"));
        settings.put("workload_requests", 100000000L);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("trace", true);
        var enabled = PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings));
        assertEquals(100000000L, integer(enabled, "workload_requests"));
        settings.put("updates", false);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("updates", true);
        for (Object bad : List.of(-1, 1.5, "100", true)) {
            settings.put("workload_requests", bad);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        }
        settings.put("workload_requests", 1);
        for (Object bad : List.of(0, -1, 65537, 1.5, "64")) {
            settings.put("max_in_flight_transactions", bad);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        }
    }

    private static Map<String, Object> published() throws Exception {
        return object(
                SibenchConfig.read(java.nio.file.Path.of("config/sibench.yaml")),
                "pixels_experiment");
    }

    /**
     * The published template targets an operation count; these cases start from no budget at all.
     */
    private static Map<String, Object> unbudgeted() throws Exception {
        var settings = published();
        settings.put("trace", false);
        settings.put("workload_requests", 0);
        settings.put("minimum_workload_requests", 0);
        return settings;
    }

    @Test
    public void fullInputMinimumRequiresTraceAndRejectsAnyCutoff() throws Exception {
        var settings = unbudgeted();
        settings.remove("minimum_workload_requests");
        assertEquals(
                0,
                integer(
                        PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)),
                        "minimum_workload_requests"));
        settings.put("minimum_workload_requests", 10000000);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("trace", true);
        assertEquals(
                10000000,
                integer(
                        PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)),
                        "minimum_workload_requests"));
        for (var conflict :
                Map.of("updates", false, "workload_requests", 10000000, "max_transactions", 1)
                        .entrySet()) {
            var invalid = new LinkedHashMap<>(settings);
            invalid.put(conflict.getKey(), conflict.getValue());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", invalid)));
        }
        for (Object invalid : List.of(-1, 1.5, "10000000", true)) {
            settings.put("minimum_workload_requests", invalid);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        }
    }

    @Test
    public void queriesAndFreshnessAreIndependentAndDefaultOff() throws Exception {
        assertThrows(
                IllegalArgumentException.class, () -> PixelsExperimentConfig.settings(Map.of()));
        var settings = PixelsExperimentConfig.settings(Map.of("pixels_experiment", published()));
        assertFalse(bool(object(settings, "queries"), "enabled"));
        assertFalse(bool(object(settings, "freshness"), "enabled"));
        for (String enabled : List.of("queries", "freshness")) {
            var variant = unbudgeted();
            var section = object(variant, enabled);
            section.put("enabled", true);
            if (enabled.equals("queries")) section.put("directory", "sql");
            variant.put(enabled, section);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", variant)));
            var trino = object(variant, "trino");
            trino.put("deployment_directory", "/opt/trino-deployment");
            variant.put("trino", trino);
            PixelsExperimentConfig.settings(Map.of("pixels_experiment", variant));
            variant.put("trace", true);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", variant)));
        }
    }

    @Test
    public void queriesAndFreshnessCanUseTheSameExternalTrino() throws Exception {
        for (String enabled : List.of("queries", "freshness")) {
            var settings = unbudgeted();
            var section = object(settings, enabled);
            section.put("enabled", true);
            if (enabled.equals("queries")) section.put("directory", "sql");
            settings.put(enabled, section);
            var trino = object(settings, "trino");
            trino.put("server", "http://trino.example:8080");
            settings.put("trino", trino);
            PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings));
            trino.put("server", "https://trino.example:8443");
            if (enabled.equals("freshness"))
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                PixelsExperimentConfig.settings(
                                        Map.of("pixels_experiment", settings)));
            else PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings));
            trino.put("server", "http://trino.example:8080");
            trino.put("deployment_directory", "/opt/trino-deployment");
            assertThrows(
                    IllegalArgumentException.class,
                    () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
            trino.put("deployment_directory", "");
            for (String invalid :
                    List.of(
                            "file:///tmp/trino",
                            "http://trino.example/v1/statement",
                            "http://user:password@trino.example")) {
                trino.put("server", invalid);
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                PixelsExperimentConfig.settings(
                                        Map.of("pixels_experiment", settings)));
            }
        }
    }

    @Test
    public void rejectsUnboundedInvalidPrefixesStaticFreshnessAndBusinessTimestampRewriting()
            throws Exception {
        var settings = unbudgeted();
        settings.put("max_transactions", -1);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("max_transactions", 1);
        settings.put("updates", false);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("max_transactions", 0);
        var freshness = object(settings, "freshness");
        freshness.put("enabled", true);
        settings.put("freshness", freshness);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
        settings.put("updates", true);
        freshness.put("column", "timestamp");
        settings.put("freshness", freshness);
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings)));
    }
}
