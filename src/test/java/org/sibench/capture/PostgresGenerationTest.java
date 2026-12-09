package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.Test;

public class PostgresGenerationTest {
    @Test
    public void nativeIqCoverageMustMatchTheClientCountsSummedOverBatches() throws Exception {
        var batch =
                Map.<String, Object>of(
                        "client",
                        Map.of(
                                "xp",
                                Map.of(
                                        "iq1", 1L, "iq2", 1L, "iq3", 0L, "iq4", 0L, "iq5", 0L,
                                        "iq6", 0L)));
        PostgresGeneration.requireIqCounts(
                List.of(batch, batch),
                Map.of("IQ-1", 2L, "IQ-2", 2L, "IQ-3", 0L, "IQ-4", 0L, "IQ-5", 0L, "IQ-6", 0L));
        assertThrows(
                IOException.class,
                () ->
                        PostgresGeneration.requireIqCounts(
                                List.of(batch, batch),
                                Map.of(
                                        "IQ-1", 1L, "IQ-2", 2L, "IQ-3", 0L, "IQ-4", 0L, "IQ-5", 0L,
                                        "IQ-6", 0L)));
        assertThrows(
                IOException.class,
                () -> PostgresGeneration.requireIqCounts(List.of(batch), Map.of()));
    }
}
