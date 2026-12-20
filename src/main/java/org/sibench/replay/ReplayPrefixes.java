package org.sibench.replay;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Fixed-size startup diagnostics. All times use the workload clock, including time before
 * admission.
 */
final class ReplayPrefixes {
    static final int STEP = 4096;
    private static final int BLOCKS = 16;
    private final int[] completed = new int[BLOCKS];
    private final long[] latest = new long[BLOCKS];
    private final long[] operations = new long[BLOCKS];
    private final long[] checksum = new long[BLOCKS];
    private final long[] sent = new long[BLOCKS];

    void sent(long sequence, long count, long order, long elapsed) {
        if (sequence > (long) STEP * BLOCKS || sequence % STEP != 0) return;
        int i = (int) (sequence / STEP) - 1;
        operations[i] = count;
        checksum[i] = order;
        sent[i] = elapsed;
    }

    void completed(long sequence, long elapsed) {
        if (sequence > (long) STEP * BLOCKS) return;
        int i = (int) ((sequence - 1) / STEP);
        completed[i]++;
        latest[i] = Math.max(latest[i], elapsed);
    }

    List<Map<String, Long>> describe() {
        var result = new ArrayList<Map<String, Long>>();
        long end = 0;
        for (int i = 0; i < BLOCKS && completed[i] == STEP && operations[i] > 0; i++) {
            end = Math.max(end, latest[i]);
            result.add(
                    Map.of(
                            "rpcs",
                            (i + 1L) * STEP,
                            "operations",
                            operations[i],
                            "operation_order_checksum",
                            checksum[i],
                            "sent_nanos",
                            sent[i],
                            "completed_nanos",
                            end));
        }
        return result;
    }
}
