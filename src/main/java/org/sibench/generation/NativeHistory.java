package org.sibench.generation;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.sibench.config.Engine;

/**
 * RowID identities in the same native database as the benchmark's rows: the baseline mapping and an
 * identity per inserted row. Row contents of earlier versions are not retained.
 */
public final class NativeHistory {
    private static final String SCHEMA = "sibench_history";

    private NativeHistory() {}

    public static void initialize(Connection database, Engine engine) throws SQLException {
        requireTransaction(database);
        if (engine != Engine.POSTGRES)
            throw new IllegalArgumentException("SQL history requires a SQL engine");
        execute(database, "CREATE SCHEMA " + SCHEMA);
        execute(database, "CREATE SEQUENCE " + SCHEMA + ".row_ids START 1");
        execute(
                database,
                "CREATE UNLOGGED TABLE "
                        + SCHEMA
                        + ".commits(transaction_id BIGINT PRIMARY KEY, "
                        + "commit_version BIGINT UNIQUE NOT NULL CHECK(commit_version > 0), source_csn BIGINT UNIQUE NOT NULL)");
        execute(
                database,
                "CREATE FUNCTION "
                        + SCHEMA
                        + ".row_identity() RETURNS trigger AS '$libdir/row_capture', "
                        + "'sibench_identity_capture' LANGUAGE C");
    }

    /**
     * Install after loading the baseline; only its identity/key mapping is copied. The caller
     * commits the DDL.
     */
    public static void install(
            Connection database,
            Engine engine,
            int tableId,
            String schema,
            String table,
            String primaryKey)
            throws SQLException {
        requireTransaction(database);
        if (!org.sibench.trace.IndexEntry.validNamespace(tableId, 0))
            throw new IllegalArgumentException("Invalid table ID");
        String source =
                PostgresDatabase.identifier(schema) + "." + PostgresDatabase.identifier(table);
        if (columns(database, source).stream()
                .anyMatch(c -> c.toLowerCase(java.util.Locale.ROOT).startsWith("_sib_")))
            throw new SQLException("Source columns must not use the reserved _sib_ prefix");
        if (engine != Engine.POSTGRES)
            throw new IllegalArgumentException("SQL history requires PostgreSQL");
        PostgresHistory.install(database, tableId, schema, table, primaryKey);
    }

    private static List<String> columns(Connection database, String table) throws SQLException {
        try (var query = database.createStatement();
                ResultSet rows = query.executeQuery("SELECT * FROM " + table + " LIMIT 0")) {
            var columns = new ArrayList<String>();
            for (int i = 1; i <= rows.getMetaData().getColumnCount(); i++)
                columns.add(rows.getMetaData().getColumnName(i));
            return columns;
        }
    }

    private static void requireTransaction(Connection database) throws SQLException {
        if (database.getAutoCommit())
            throw new SQLException("History DDL requires an explicit transaction");
    }

    private static void execute(Connection database, String sql) throws SQLException {
        try (var statement = database.createStatement()) {
            statement.execute(sql);
        }
    }
}
