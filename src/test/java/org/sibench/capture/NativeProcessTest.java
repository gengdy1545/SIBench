package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class NativeProcessTest {
    @Rule public TemporaryFolder folder = new TemporaryFolder();

    @Test(timeout = 5000)
    public void finiteSourceClientCompletesWithoutAWallClockBudget() throws Exception {
        Path root = folder.newFolder().toPath();
        var result =
                NativeProcess.run(
                        "finite",
                        List.of("/bin/sh", "-c", "sleep 0.2; echo complete"),
                        Map.of(),
                        root,
                        root.resolve("logs"),
                        null,
                        () -> {});
        assertEquals(0, result.exit());
        assertEquals("complete\n", result.stdout());
    }

    @Test
    public void anExistingLogIsNeverOverwritten() throws Exception {
        Path root = folder.newFolder().toPath(), logs = Files.createDirectory(root.resolve("logs"));
        Files.writeString(logs.resolve("client.err"), "earlier evidence");
        assertThrows(
                java.nio.file.FileAlreadyExistsException.class,
                () ->
                        NativeProcess.run(
                                "client",
                                List.of("/bin/sh", "-c", "echo replaced >&2"),
                                Map.of(),
                                root,
                                logs,
                                null,
                                () -> {}));
        assertEquals("earlier evidence", Files.readString(logs.resolve("client.err")));
    }

    @Test
    public void timeoutStopsTheNativeClientAndKeepsItsDiagnostics() throws Exception {
        Path root = folder.newFolder().toPath(), pid = root.resolve("client.pid");
        long started = System.nanoTime();
        var error =
                assertThrows(
                        IOException.class,
                        () ->
                                NativeProcess.run(
                                        "blocked",
                                        List.of(
                                                "/bin/sh",
                                                "-c",
                                                "echo $$ > \"$1\"; echo started; exec sleep 30",
                                                "timeout-probe",
                                                pid.toString()),
                                        Map.of(),
                                        root,
                                        root.resolve("logs"),
                                        java.time.Duration.ofMillis(500)));
        assertTrue(error.getMessage().contains("timed out: blocked"));
        assertTrue(System.nanoTime() - started < java.util.concurrent.TimeUnit.SECONDS.toNanos(3));
        assertEquals("started\n", Files.readString(root.resolve("logs/blocked.out")));
        var child = ProcessHandle.of(Long.parseLong(Files.readString(pid).strip()));
        if (child.isPresent()) child.get().onExit().get(3, java.util.concurrent.TimeUnit.SECONDS);
        assertFalse(child.isPresent() && child.get().isAlive());
    }

    @Test
    public void captureFailureStopsTheClientWithoutAnExecutionTimeout() throws Exception {
        Path root = folder.newFolder().toPath();
        var failure = new IOException("capture failed");
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        long started = System.nanoTime();
        var actual =
                assertThrows(
                        IOException.class,
                        () ->
                                NativeProcess.run(
                                        "capture-failure",
                                        List.of("sleep", "30"),
                                        Map.of(),
                                        root,
                                        root.resolve("logs"),
                                        null,
                                        () -> {
                                            if (calls.incrementAndGet() > 1) throw failure;
                                        }));
        assertSame(failure, actual);
        assertTrue(System.nanoTime() - started < java.util.concurrent.TimeUnit.SECONDS.toNanos(3));
    }
}
