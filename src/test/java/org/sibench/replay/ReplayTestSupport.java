package org.sibench.replay;

import java.util.Optional;

/** Single-client, unbatched full replay for fixtures that exercise Trace semantics. */
public final class ReplayTestSupport {
    private ReplayTestSupport() {}

    public static ReplayConfig fullReplay(boolean secondaryIndexes) {
        return new ReplayConfig(
                secondaryIndexes, 0, 0, 0, 0, 1, 4096, 60, 1, 1 << 20, Optional.empty());
    }
}
