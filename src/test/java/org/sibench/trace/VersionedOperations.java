package org.sibench.trace;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.sibench.trace.IndexOperationTrace.Operation;

/** Deterministic version histories shared by reference-model and backend differential tests. */
public final class VersionedOperations {
    private VersionedOperations() {}

    public static final int TABLE = 5, ROWS = 300, VALUES = 17;

    /** Baseline rows in shuffled order (the secondary run is not in PK order), then versions. */
    public static List<Operation> stream(long seed) {
        var random = new Random(seed);
        var operations = new ArrayList<Operation>();
        var order = new ArrayList<Integer>();
        for (int id = 1; id <= ROWS; id++) order.add(id);
        java.util.Collections.shuffle(order, random);
        long event = 0;
        for (int id : order) {
            Operation primary =
                    IndexOperationTrace.write(
                            ++event,
                            IndexOperationTrace.INSERT,
                            TABLE,
                            0,
                            IndexKey.ofInt(id),
                            0,
                            1 + id / 100,
                            id,
                            id);
            operations.add(primary);
            operations.add(
                    primary.withIndex(1, IndexKey.ofInt(id % VALUES), IndexOperationTrace.INSERT));
            operations.add(
                    primary.withIndex(2, IndexKey.ofInt(id % 5), IndexOperationTrace.INSERT));
        }
        int top = ROWS + 41;
        int[] value1 = new int[top], value2 = new int[top];
        boolean[] alive = new boolean[top];
        long[] rowId = new long[top];
        for (int id = 1; id <= ROWS; id++) {
            value1[id] = id % VALUES;
            value2[id] = id % 5;
            alive[id] = true;
            rowId[id] = id;
        }
        long version = 0, nextRow = 1_000;
        for (int round = 0; round < 120; round++) {
            version++;
            long transaction = version;
            int ordinal = 0;
            for (int n = 1 + random.nextInt(3); n > 0; n--) {
                int id = 1 + random.nextInt(ROWS + 40);
                ordinal++;
                if (alive[id] && random.nextInt(5) == 0) {
                    Operation delete =
                            IndexOperationTrace.write(
                                            ++event,
                                            IndexOperationTrace.LOGICAL_DELETE,
                                            TABLE,
                                            0,
                                            IndexKey.ofInt(id),
                                            version,
                                            0,
                                            0,
                                            rowId[id])
                                    .withTransaction(transaction, ordinal);
                    operations.add(delete);
                    operations.add(
                            delete.withIndex(
                                    1,
                                    IndexKey.ofInt(value1[id]),
                                    IndexOperationTrace.LOGICAL_DELETE));
                    operations.add(
                            delete.withIndex(
                                    2,
                                    IndexKey.ofInt(value2[id]),
                                    IndexOperationTrace.LOGICAL_DELETE));
                    alive[id] = false;
                    continue;
                }
                // An insert, or a reinsert after a delete, is a new row identity.
                if (!alive[id]) rowId[id] = ++nextRow;
                int newOne = random.nextInt(VALUES), newTwo = random.nextInt(5);
                Operation upsert =
                        IndexOperationTrace.write(
                                        ++event,
                                        IndexOperationTrace.UPSERT,
                                        TABLE,
                                        0,
                                        IndexKey.ofInt(id),
                                        version,
                                        77,
                                        event,
                                        rowId[id])
                                .withTransaction(transaction, ordinal);
                operations.add(upsert);
                if (alive[id]) {
                    if (value1[id] != newOne)
                        operations.add(
                                upsert.withIndex(
                                        1,
                                        IndexKey.ofInt(value1[id]),
                                        IndexOperationTrace.LOGICAL_DELETE));
                    if (value2[id] != newTwo)
                        operations.add(
                                upsert.withIndex(
                                        2,
                                        IndexKey.ofInt(value2[id]),
                                        IndexOperationTrace.LOGICAL_DELETE));
                }
                operations.add(
                        upsert.withIndex(1, IndexKey.ofInt(newOne), IndexOperationTrace.UPSERT));
                operations.add(
                        upsert.withIndex(2, IndexKey.ofInt(newTwo), IndexOperationTrace.UPSERT));
                value1[id] = newOne;
                value2[id] = newTwo;
                alive[id] = true;
            }
        }
        return operations;
    }
}
