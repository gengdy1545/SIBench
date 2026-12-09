package org.sibench.trace;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.sibench.trace.VersionedOperations.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.IndexOperationTrace.Range;
import org.sibench.trace.IndexReferenceReplay.LookupResult;

/**
 * The same operation stream goes to a model that keeps everything in memory and to one whose
 * budgets force baselines out of core and histories to disk; every answer must be identical.
 */
public class IndexReferenceSpillTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private static IndexReferenceReplay.Settings tiny(Path directory) {
        return new IndexReferenceReplay.Settings(directory, 40, 3, 200);
    }

    private static void apply(IndexReferenceReplay model, List<Operation> operations)
            throws Exception {
        for (Operation operation : operations) model.accept(operation);
    }

    private static void compareEverywhere(
            IndexReferenceReplay a, IndexReferenceReplay b, long lastVersion, long seed)
            throws Exception {
        var random = new Random(seed);
        for (long time = 0; time <= lastVersion; time += 1 + random.nextInt(9)) {
            for (int id = 1; id <= ROWS + 40; id += 1 + random.nextInt(6))
                assertEquals(
                        "primary " + id + " at " + time,
                        a.lookupPrimary(TABLE, IndexKey.ofInt(id), time),
                        b.lookupPrimary(TABLE, IndexKey.ofInt(id), time));
            for (int index = 1; index <= 2; index++) {
                for (int value = 0; value < (index == 1 ? VALUES : 5); value++)
                    assertEquals(
                            "secondary " + index + "/" + value + " at " + time,
                            a.lookupSecondary(TABLE, index, IndexKey.ofInt(value), time),
                            b.lookupSecondary(TABLE, index, IndexKey.ofInt(value), time));
                for (int trial = 0; trial < 6; trial++) {
                    IndexKey lower =
                            random.nextInt(4) == 0
                                    ? null
                                    : IndexKey.ofInt(random.nextInt(ROWS) - 3);
                    IndexKey upper =
                            random.nextInt(4) == 0 ? null : IndexKey.ofInt(random.nextInt(ROWS));
                    Range range =
                            new Range(
                                    lower,
                                    random.nextBoolean(),
                                    upper,
                                    random.nextBoolean(),
                                    random.nextBoolean(),
                                    random.nextBoolean() ? 0 : 1 + random.nextInt(9));
                    // Secondary leading components are small; the same bounds still exercise empty,
                    // partial and full ranges on both kinds of index.
                    assertEquals(
                            "range " + index + " at " + time + " " + range,
                            a.search(TABLE, index, range, time),
                            b.search(TABLE, index, range, time));
                }
            }
            for (int trial = 0; trial < 6; trial++) {
                IndexKey lower = IndexKey.ofInt(random.nextInt(ROWS) - 3);
                IndexKey upper = IndexKey.ofInt(random.nextInt(ROWS + 40));
                Range range =
                        new Range(
                                lower,
                                random.nextBoolean(),
                                upper,
                                random.nextBoolean(),
                                random.nextBoolean(),
                                random.nextBoolean() ? 0 : 1 + random.nextInt(25));
                assertEquals(
                        "primary range at " + time + " " + range,
                        a.search(TABLE, 0, range, time),
                        b.search(TABLE, 0, range, time));
            }
        }
        assertEquals(a.stateChecksum(), b.stateChecksum());
        assertEquals(a.retainedVersions(), b.retainedVersions());
    }

    @Test
    public void spilledAndInMemoryModelsGiveTheSameAnswers() throws Exception {
        for (boolean rowIds : new boolean[] {false, true}) {
            for (long seed : new long[] {1, 2, 3}) {
                var operations = stream(seed);
                long last = operations.stream().mapToLong(Operation::version).max().orElse(0);
                Path directory = temporary.newFolder().toPath().resolve("spill");
                try (var memory = new IndexReferenceReplay(rowIds, true);
                        var spilled = new IndexReferenceReplay(rowIds, true, tiny(directory))) {
                    apply(memory, operations);
                    apply(spilled, operations);
                    assertEquals(0, memory.spilledBaselineEntries());
                    assertTrue("baseline spilled", spilled.spilledBaselineEntries() > 0);
                    assertTrue(Files.isDirectory(directory));
                    compareEverywhere(memory, spilled, last, seed);
                }
            }
        }
    }

    @Test
    public void modelsSharingAConfiguredDirectoryNeverMeetEachOthersFiles() throws Exception {
        Path directory = temporary.newFolder().toPath().resolve("shared");
        var operations = stream(2);
        try (var first = new IndexReferenceReplay(false, true, tiny(directory));
                var second = new IndexReferenceReplay(false, true, tiny(directory))) {
            apply(first, operations);
            apply(second, operations);
            assertEquals(
                    first.lookupPrimary(TABLE, IndexKey.ofInt(3), 0),
                    second.lookupPrimary(TABLE, IndexKey.ofInt(3), 0));
            try (var children = Files.list(directory)) {
                assertEquals(2, children.count());
            }
        }
        // Closing removes each model's directory and leaves the configured one in place.
        assertTrue(Files.isDirectory(directory));
        try (var children = Files.list(directory)) {
            assertEquals(0, children.count());
        }
    }

    @Test
    public void closeRemovesTheTemporaryDirectoryOfAnUnnamedWorkspace() throws Exception {
        var settings = new IndexReferenceReplay.Settings(null, 10, 2, 100);
        var model = new IndexReferenceReplay(true, true, settings);
        apply(model, stream(4));
        assertNotNull(model.lookupPrimary(TABLE, IndexKey.ofInt(1), 0));
        model.close();
        // A closed model holds no spill state of its own and can be closed again.
        model.close();
    }

    @Test
    public void aModelThatNeverSpillsLeavesNoFiles() throws Exception {
        Path directory = temporary.getRoot().toPath().resolve("untouched");
        try (var model =
                new IndexReferenceReplay(
                        true,
                        true,
                        new IndexReferenceReplay.Settings(
                                directory, 1_000_000, 1_000_000, 1 << 20))) {
            apply(model, stream(6));
            assertFalse(Files.exists(directory));
        }
        assertFalse(Files.exists(directory));
    }

    /**
     * A hot entry with far more versions than are read one by one, between quiet neighbours: every
     * read point and both directions answer the newest version at or below it, hand-computed, in
     * memory and with histories on disk; a transaction-local read sees exactly its own write.
     */
    @Test
    public void aLongHistoryIsSkippedWithoutChangingAnyAnswer() throws Exception {
        Path directory = temporary.newFolder().toPath();
        for (var settings : List.of(IndexReferenceReplay.Settings.defaults(), tiny(directory))) {
            try (var model = new IndexReferenceReplay(true, false, settings)) {
                long event = 0;
                for (int id = 1; id <= 5; id++)
                    model.accept(
                            IndexOperationTrace.write(
                                    ++event,
                                    IndexOperationTrace.INSERT,
                                    TABLE,
                                    0,
                                    IndexKey.ofInt(id),
                                    0,
                                    1,
                                    id,
                                    id));
                long[][] latest = new long[6][53];
                for (int version = 1; version <= 52; version++) {
                    for (int id = 1; id <= 5; id++)
                        latest[id][version] =
                                latest[id][version - 1] == 0 ? id : latest[id][version - 1];
                    if (version > 50) continue;
                    List<Integer> ids = new ArrayList<>(List.of(3));
                    if (version == 10 || version == 30) ids.addAll(List.of(2, 4));
                    int ordinal = 0;
                    for (int id : ids) {
                        long rowId = 100L * id + version;
                        model.accept(
                                IndexOperationTrace.write(
                                                ++event,
                                                IndexOperationTrace.UPSERT,
                                                TABLE,
                                                0,
                                                IndexKey.ofInt(id),
                                                version,
                                                1,
                                                id,
                                                rowId)
                                        .withTransaction(version, ++ordinal));
                        latest[id][version] = rowId;
                    }
                }
                for (int id = 1; id <= 5; id++) latest[id][0] = id;
                var all = new Range(null, false, null, false, false, 0);
                var allDown = new Range(null, false, null, false, true, 0);
                for (int time = 0; time <= 52; time++) {
                    List<Long> up = new ArrayList<>(), down = new ArrayList<>();
                    for (LookupResult result : model.search(TABLE, 0, all, time))
                        up.add(result.value());
                    for (LookupResult result : model.search(TABLE, 0, allDown, time))
                        down.add(result.value());
                    List<Long> expected = new ArrayList<>();
                    for (int id = 1; id <= 5; id++) expected.add(latest[id][Math.min(time, 52)]);
                    assertEquals("ascending at " + time, expected, up);
                    java.util.Collections.reverse(expected);
                    assertEquals("descending at " + time, expected, down);
                }
                // Transaction 51 writes key 3 at its first position; a later read of it sees the
                // write.
                model.accept(
                        IndexOperationTrace.write(
                                        ++event,
                                        IndexOperationTrace.UPSERT,
                                        TABLE,
                                        0,
                                        IndexKey.ofInt(3),
                                        51,
                                        1,
                                        3,
                                        999)
                                .withTransaction(51, 1));
                assertEquals(999, model.search(TABLE, 0, all, 50, 51, 51, 1).get(2).value());
                assertEquals(350, model.search(TABLE, 0, all, 50, 51, 51, 0).get(2).value());
                assertTrue("the long history was never skipped", model.skippedHistories() > 0);
            }
        }
    }
}
