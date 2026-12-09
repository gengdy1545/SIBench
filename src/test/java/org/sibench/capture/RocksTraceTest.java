package org.sibench.capture;

import static org.junit.Assert.*;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.replay.ReplayConfig;

public class RocksTraceTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void abortedTailDoesNotAdvanceThePublishedWatermark() throws Exception {
        var schema =
                org.sibench.schema.SourceSchema.of(
                        "ycsb", Path.of("benchmark/YCSB"), Map.of("fieldcount", 1));
        for (boolean commit : List.of(false, true)) {
            Path directory = temporary.getRoot().toPath().resolve("tail-" + commit);
            Map<String, Object> manifest;
            try (var trace = new RocksTrace(directory, schema, true, null)) {
                trace.baseline(
                        new org.sibench.generation.RocksDbRows.Row(10, "key", new byte[][] {{1}}));
                trace.finishBaseline(1);
                trace.event(
                        new org.sibench.generation.RocksDbRows.Event(
                                "read", "key", 10, 1, 0, 1, 0, commit));
                trace.event(
                        new org.sibench.generation.RocksDbRows.Event(
                                "insert", "key", 10, 2, 1, 0, 0, false));
                trace.close();
                manifest =
                        trace.publish(
                                Map.of("input", "hand-specified committed and aborted events"));
            }
            assertEquals(commit ? 1L : 0L, manifest.get("last_resolved_version"));
            assertEquals(commit ? 1L : 2L, manifest.get("aborted_transactions"));
            var checked =
                    org.sibench.replay.ReplayInput.check(
                            directory, new ReplayConfig(true, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20));
            assertEquals(1L, ((Map<?, ?>) checked.get("workload")).get("effective_requests"));
        }
    }
}
