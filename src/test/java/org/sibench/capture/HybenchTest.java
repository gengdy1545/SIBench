package org.sibench.capture;

import static org.junit.Assert.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import org.junit.Test;
import org.sibench.generation.PostgresFixture;
import org.sibench.trace.IndexCatalog;

public class HybenchTest extends PostgresFixture {
    private static long number(Connection db, String sql) throws SQLException {
        try (var query = db.createStatement();
                var result = query.executeQuery(sql)) {
            assertTrue(result.next());
            long value = result.getLong(1);
            assertFalse(result.next());
            return value;
        }
    }

    @Test
    public void loadsEightTablesPreservesNullsAndStartsSequencesAfterLoadedKeys() throws Exception {
        Path data = temporary.newFolder().toPath();
        InputFixtures.hybenchRows(data);
        try (var db = connect()) {
            var counts = Hybench.load(db, InputFixtures.hybenchSource(), data);
            assertEquals(8, counts.size());
            assertTrue(counts.values().stream().allMatch(n -> n == 1));
            for (var count : counts.entrySet())
                assertEquals(
                        count.getValue().longValue(),
                        number(db, "SELECT count(*) FROM " + count.getKey()));
            assertEquals(1, number(db, "SELECT count(*) FROM transfer WHERE fresh_ts IS NULL"));
            // PostgreSQL CHAR comparison ignores padding, while generic VARCHAR encoding retains
            // it.
            assertEquals(1, number(db, "SELECT count(*) FROM transfer WHERE type='salary'"));
            assertEquals(1, number(db, "SELECT count(*) FROM transfer WHERE type='salary '"));
            for (String table : new String[] {"transfer", "checking", "loanapps", "loantrans"}) {
                long max = number(db, "SELECT max(id) FROM " + table);
                try (var q = db.createStatement()) {
                    q.executeUpdate("INSERT INTO " + table + "(id) VALUES(DEFAULT)");
                }
                assertEquals(max + 1, number(db, "SELECT max(id) FROM " + table));
            }
            assertEquals(
                    1,
                    number(
                            db,
                            "SELECT count(*) FROM transfer WHERE id=11 AND fresh_ts IS NOT NULL"));
            assertEquals(
                    13,
                    number(
                            db,
                            "SELECT count(*) FROM pg_indexes WHERE schemaname='public' AND indexname NOT LIKE '%_pkey'"));
            var catalog =
                    IndexCatalog.fromSchema(
                                    org.sibench.schema.SourceSchema.hybench(
                                            InputFixtures.hybenchSource()))
                            .definitions();
            assertEquals(21, catalog.size());
            var type =
                    catalog.stream()
                            .filter(i -> i.name().equals("idx_transfer_3"))
                            .findFirst()
                            .orElseThrow();
            assertEquals("varchar", type.type());
            assertFalse(type.encode("salary").equals(type.encode("salary ")));
            assertTrue(db.getAutoCommit());
        }
    }

    @Test
    public void malformedCsvRollsBackTheLoadWithoutDroppingInput() throws Exception {
        Path data = temporary.newFolder().toPath();
        InputFixtures.hybenchRows(data);
        Files.writeString(
                data.resolve("loanTrans.csv"),
                "40,1,30,100,accept,2023-01-01 00:00:00,30,,0,extra\n");
        try (var db = connect()) {
            assertThrows(
                    SQLException.class,
                    () -> Hybench.load(db, InputFixtures.hybenchSource(), data));
            assertEquals(
                    0,
                    number(
                            db,
                            "SELECT count(*) FROM information_schema.tables WHERE table_schema='public'"));
            assertTrue(db.getAutoCommit());
            assertTrue(Files.exists(data.resolve("customer.csv")));
        }
    }
}
