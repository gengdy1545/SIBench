package org.sibench.generation;

import static org.junit.Assert.*;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.Timeout;

/** Bounded native PostgreSQL lifecycle for shared SQL correctness tests. */
public abstract class PostgresFixture {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    @Rule public Timeout timeout = Timeout.seconds(90);
    private PostgresDatabase cluster;

    @Before
    public void start() throws Exception {
        String runtime = System.getProperty("sibench.postgres.runtime");
        assertNotNull(
                "Build the pinned PostgreSQL runtime and set sibench.postgres.runtime", runtime);
        cluster =
                PostgresDatabase.create(
                        Path.of(runtime),
                        temporary.getRoot().toPath().resolve("cluster"),
                        Map.of("shared_buffers", "16MB", "fsync", "off", "autovacuum", "off"));
    }

    @After
    public void stop() throws Exception {
        if (cluster != null) cluster.close();
    }

    protected Connection connect() throws SQLException {
        return cluster.connect("sql-fixture");
    }
}
