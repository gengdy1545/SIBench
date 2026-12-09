package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SysbenchControlStatementsTest {
    @Rule public TemporaryFolder folder = new TemporaryFolder();

    /**
     * The pinned oltp_read_write.lua shape: prepared at connect, one begin() and one commit() per
     * event.
     */
    private static final String EXPLICIT =
            """
            require("oltp_common")

            function prepare_statements()
               if not sysbench.opt.skip_trx then
                  prepare_begin()
                  prepare_commit()
               end
               prepare_point_selects()
            end

            function event()
               if not sysbench.opt.skip_trx then
                  begin()
               end
               execute_point_selects()
               if not sysbench.opt.skip_trx then
                  commit()
               end
               check_reconnect()
            end
            """;

    /** oltp_delete.lua / oltp_update_index.lua: no control calls at all, autocommit. */
    private static final String AUTOCOMMIT =
            """
            require("oltp_common")

            function prepare_statements()
               prepare_for_each_table("deletes")
            end

            function event()
               param[tnum].deletes[1]:set(id)
               stmt[tnum].deletes:execute()
               check_reconnect()
            end
            """;

    @Test
    public void anExplicitTransactionScriptIssuesTwoControlStatementsPerEvent() {
        var derived = SysbenchControlStatements.derive(EXPLICIT, false, 8000, 0);
        assertFalse(derived.skipTrx());
        assertEquals(1, derived.beginCallsPerEvent());
        assertEquals(1, derived.commitCallsPerEvent());
        assertEquals(16000L, derived.controlStatements());
        assertTrue(derived.explicitTransactions());
        // The prepare-time prepare_begin()/prepare_commit() are not counted; neither is the
        // definition of begin()/commit() in oltp_common.lua.
        var definitions =
                SysbenchControlStatements.derive(
                        "function begin()\n  stmt.begin:execute()\nend\nfunction commit()\nend\n",
                        false,
                        10,
                        0);
        assertEquals(0, definitions.beginCallsPerEvent());
        assertEquals(0, definitions.commitCallsPerEvent());
    }

    @Test
    public void skipTrxOnRemovesEveryControlStatementOfTheSameScript() {
        var derived = SysbenchControlStatements.derive(EXPLICIT, true, 8000, 0);
        assertTrue(derived.skipTrx());
        assertEquals(1, derived.beginCallsPerEvent());
        assertEquals(1, derived.commitCallsPerEvent());
        assertEquals(0L, derived.controlStatements());
        assertFalse(derived.explicitTransactions());
        assertEquals(0L, derived.controlStatements() / 8000);
    }

    @Test
    public void anAutocommitScriptHasNoControlStatementsEitherWay() {
        for (boolean skipTrx : new boolean[] {false, true}) {
            var derived = SysbenchControlStatements.derive(AUTOCOMMIT, skipTrx, 5000, 0);
            assertEquals(0, derived.beginCallsPerEvent());
            assertEquals(0, derived.commitCallsPerEvent());
            assertEquals(0L, derived.controlStatements());
            assertFalse(derived.explicitTransactions());
        }
    }

    @Test
    public void theScriptIsReadFromItsOwnFileAndCommentsAreNotCalls() throws Exception {
        Path lua = folder.newFolder("lua").toPath().resolve("script.lua");
        Files.writeString(
                lua,
                "-- begin() in a comment\n"
                        + "--[[ begin() in a block comment\n commit() ]]\n"
                        + "function event()\n  begin()  -- the real one\n  commit()\nend\n");
        var derived = SysbenchControlStatements.derive(lua, false, 3, 0);
        assertEquals(1, derived.beginCallsPerEvent());
        assertEquals(1, derived.commitCallsPerEvent());
        assertEquals(6L, derived.controlStatements());
    }

    @Test
    public void ignoredStatementIsExcludedButItsRetriedBeginIsCounted() throws Exception {
        // Two commits plus one aborted attempt: 5 counted BEGIN/COMMIT calls; the driver's
        // direct PQexec(ROLLBACK) bypasses its counters, and the failed INSERT is only an error.
        var explicit = SysbenchControlStatements.derive(EXPLICIT, false, 2, 1);
        assertEquals(5L, explicit.controlStatements());
        assertEquals(1L, explicit.describe().get("retry_begin_statements"));
        assertEquals(2L, explicit.describe().get("control_statements_per_event"));
        var counts = java.util.Map.of("ignored errors", 1L);
        assertEquals(4, PostgresSysbench.certifiedExecutions("controlled", counts, 5, 1, 1));
        assertEquals(5, SysbenchControlStatements.requireAgreement("controlled", 9, 4, explicit));
        assertThrows(
                IOException.class,
                () -> PostgresSysbench.certifiedExecutions("controlled", counts, 5, 0, 1));
        assertThrows(
                IOException.class,
                () -> PostgresSysbench.certifiedExecutions("controlled", counts, 5, 1, 0));
        assertThrows(
                IOException.class,
                () ->
                        PostgresSysbench.certifiedExecutions(
                                "controlled", java.util.Map.of(), 5, 1, 1));
        assertThrows(
                IOException.class,
                () -> SysbenchControlStatements.requireAgreement("controlled", 10, 4, explicit));
        assertEquals(
                0, SysbenchControlStatements.derive(AUTOCOMMIT, false, 2, 1).controlStatements());
        assertEquals(0, SysbenchControlStatements.derive(EXPLICIT, true, 2, 1).controlStatements());
    }

    @Test
    public void theResidualCrossCheckFailsWhenTheServerObservedAnotherCount() throws Exception {
        var explicit = SysbenchControlStatements.derive(EXPLICIT, false, 100, 0);
        // 100 events x (10 point selects + 1 index update + 1 non-index update + delete + insert)
        // plus 200 control statements; the server sees only the executed statements.
        long clientStatements = 1400L;
        long serverExecutions = 1200L;
        assertEquals(
                200L,
                SysbenchControlStatements.requireAgreement(
                        "oltp_read_write", clientStatements, serverExecutions, explicit));

        var autocommit = SysbenchControlStatements.derive(AUTOCOMMIT, false, 50, 0);
        assertEquals(
                0L,
                SysbenchControlStatements.requireAgreement("oltp_delete", 50L, 50L, autocommit));
        var failure =
                assertThrows(
                        IOException.class,
                        () ->
                                SysbenchControlStatements.requireAgreement(
                                        "oltp_delete", 50L, 49L, autocommit));
        assertTrue(failure.getMessage().startsWith("oltp_delete:"));
        assertTrue(failure.getMessage().contains("derive 0 control statements"));
        assertTrue(
                failure.getMessage().contains("the server trace has only 1 unexecuted statements"));

        // The script text calls begin() and commit(), but skip_trx guards both, so a residual of
        // 2 x events must fail.
        assertTrue(
                assertThrows(
                                IOException.class,
                                () ->
                                        SysbenchControlStatements.requireAgreement(
                                                "oltp_read_write",
                                                1200L,
                                                1000L,
                                                SysbenchControlStatements.derive(
                                                        EXPLICIT, true, 100, 0)))
                        .getMessage()
                        .contains("skip_trx=true"));
    }

    @Test
    public void thePinnedScriptsDeriveTheCountsTheUpstreamSourceDefines() throws Exception {
        Path lua = Path.of("benchmark/sysbench/src/lua");
        assertEquals(
                200L,
                SysbenchControlStatements.derive(lua.resolve("oltp_read_write.lua"), false, 100, 0)
                        .controlStatements());
        assertEquals(
                0L,
                SysbenchControlStatements.derive(lua.resolve("oltp_read_write.lua"), true, 100, 0)
                        .controlStatements());
        for (String script :
                List.of("oltp_delete", "oltp_update_index", "oltp_update_non_index", "oltp_insert"))
            assertEquals(
                    script,
                    0L,
                    SysbenchControlStatements.derive(lua.resolve(script + ".lua"), false, 100, 0)
                            .controlStatements());
        assertEquals(
                200L,
                SysbenchControlStatements.derive(lua.resolve("oltp_write_only.lua"), false, 100, 0)
                        .controlStatements());
        assertEquals(
                200L,
                SysbenchControlStatements.derive(lua.resolve("oltp_read_only.lua"), false, 100, 0)
                        .controlStatements());
    }
}
