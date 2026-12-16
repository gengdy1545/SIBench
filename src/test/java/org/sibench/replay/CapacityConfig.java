package org.sibench.replay;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;

/**
 * Replay settings shared by the capacity diagnostics: the Trace's index scope and optional runtime
 * dispatch settings.
 */
final class CapacityConfig {
    private CapacityConfig() {}

    static ReplayConfig of(Path trace, int clients) throws IOException {
        boolean secondary =
                org.sibench.trace.TraceManifest.secondaryIndexes(
                        org.sibench.trace.TraceManifest.read(trace));
        String runtime = System.getProperty("sibench.driver.config");
        if (runtime != null) {
            var configured =
                    ReplayConfig.from(org.sibench.config.SibenchConfig.read(Path.of(runtime)));
            return new ReplayConfig(
                    secondary,
                    0,
                    0,
                    0,
                    0,
                    clients,
                    configured.maxInFlight(),
                    configured.requestTimeoutSeconds(),
                    configured.writeBatchOperations(),
                    configured.writeBatchBytes(),
                    Optional.empty());
        }
        return new ReplayConfig(
                secondary, 0, 0, 0, 0, clients, 4096, 60, 64, 1 << 20, Optional.empty());
    }
}
