package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.*;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.schema.SourceSchema;

/**
 * Exercises pipe buffering, report processing and tracer barriers together, without a native
 * service.
 */
public class PixelsApplyTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test(timeout = 15000)
    public void smallFramesReleaseTheWindowOnlyAfterExportAndDrainNormally() throws Exception {
        run(false);
    }

    @Test(timeout = 15000)
    public void aSinkFailureBreaksTheBudgetWaitWithItsOriginalCause() throws Exception {
        run(true);
    }

    private void run(boolean fail) throws Exception {
        var budget = new PixelsRequestBudget(3, 1);
        var source =
                SourceSchema.of("sysbench", Path.of("benchmark/sysbench"), Map.of("tables", 1L));
        try (var trace =
                        new PixelsTrace(
                                temporary.newFolder().toPath().resolve("trace"), source, budget);
                var listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                var capture = new PixelsCapture(trace, listener, "test")) {
            trace.register(Map.of(7L, new PixelsTrace.Table("sbtest1", 1, 9, "int")));
            capture.acceptTracer(Duration.ofSeconds(10));
            try (var process = new Sink(listener.getLocalPort(), fail);
                    var apply =
                            new PixelsApply(
                                    process,
                                    new Socket(),
                                    process.reports,
                                    capture,
                                    budget,
                                    null)) {
                capture.synced(
                        () -> trace.finishBaseline(Map.of("sbtest1", 1L)), Duration.ofSeconds(5));
                budget.begin();
                assertTrue(apply.admit());
                apply.frame(7, ByteBuffer.allocate(8).putLong(10).array());
                // A whole frame is far smaller than the 1 MiB output buffer. Admission must flush
                // it.
                if (fail) {
                    IOException error = assertThrows(IOException.class, apply::admit);
                    var stack = new StringWriter();
                    error.printStackTrace(new PrintWriter(stack));
                    assertTrue(
                            stack.toString(), stack.toString().contains("injected commit failure"));
                } else {
                    assertTrue(apply.admit());
                    apply.frame(7, ByteBuffer.allocate(8).putLong(11).array());
                    assertFalse(apply.admit());
                    apply.finish(new CdcInput.Counts(2, 2, 2, 0), Duration.ofSeconds(5));
                    capture.synced(trace::finish, Duration.ofSeconds(5));
                    budget.finish();
                    assertEquals(4L, budget.report().get("effective_requests"));
                    assertEquals(1L, budget.report().get("overshoot_requests"));
                    assertEquals(2L, budget.report().get("completed_transactions"));
                    assertEquals(1L, budget.report().get("peak_in_flight_transactions"));
                }
                process.destroy();
                capture.close();
            }
        }
    }

    /** A scripted sink and tracer. Each input frame represents one committed update of key 1. */
    private static final class Sink extends Process implements AutoCloseable {
        final PipedInputStream input = new PipedInputStream(4096);
        final PipedOutputStream frames = new PipedOutputStream(input);
        final PipedWriter lines = new PipedWriter();
        final BufferedReader reports = new BufferedReader(new PipedReader(lines));
        final CompletableFuture<Integer> exit = new CompletableFuture<>();
        final Socket tracer;
        final DataOutputStream facts;

        Sink(int port, boolean fail) throws IOException {
            tracer = new Socket(InetAddress.getLoopbackAddress(), port);
            facts = new DataOutputStream(tracer.getOutputStream());
            facts.writeInt(0x53495854);
            facts.writeUTF("test");
            fact(PixelsTrace.PUT, 1, 100);
            daemon(
                    () -> {
                        var barriers = new DataInputStream(tracer.getInputStream());
                        while (!tracer.isClosed()) fact(10, 0, barriers.readLong());
                    });
            daemon(
                    () -> {
                        var data = new DataInputStream(input);
                        var report = new PrintWriter(lines, true);
                        while (true) {
                            int table = data.readInt();
                            if (table == -3) {
                                report.println("E");
                                exit.complete(0);
                                return;
                            }
                            byte[] bytes = data.readNBytes(data.readInt());
                            if (table == -2) continue;
                            if (fail) {
                                report.println("F injected commit failure");
                                continue;
                            }
                            long timestamp = ByteBuffer.wrap(bytes).getLong();
                            report.println("B " + timestamp);
                            fact(PixelsTrace.LOOKUP, timestamp, timestamp + 90);
                            fact(PixelsTrace.UPDATE, timestamp, timestamp + 91);
                            report.println("P " + timestamp + " 1");
                            report.println("C " + timestamp);
                        }
                    });
        }

        private synchronized void fact(int kind, long timestamp, long rowId) throws IOException {
            facts.writeByte(kind);
            facts.writeLong(kind == 10 ? 0 : 7);
            facts.writeLong(kind == 10 ? 0 : 9);
            facts.writeLong(timestamp);
            byte[] key = kind == 10 ? new byte[0] : ByteBuffer.allocate(4).putInt(1).array();
            facts.writeInt(key.length);
            facts.write(key);
            facts.writeLong(rowId);
            facts.writeLong(1);
            facts.writeInt(0);
            facts.writeInt(0);
            facts.flush();
        }

        private void daemon(PixelsCapture.Step action) {
            var worker =
                    new Thread(
                            () -> {
                                try {
                                    action.run();
                                } catch (Exception error) {
                                    if (!exit.isDone()) exit.completeExceptionally(error);
                                }
                            });
            worker.setDaemon(true);
            worker.start();
        }

        @Override
        public OutputStream getOutputStream() {
            return frames;
        }

        @Override
        public InputStream getInputStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public InputStream getErrorStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public int waitFor() throws InterruptedException {
            try {
                return exit.get();
            } catch (java.util.concurrent.ExecutionException error) {
                throw new AssertionError(error.getCause());
            }
        }

        @Override
        public int exitValue() {
            if (!exit.isDone()) throw new IllegalThreadStateException();
            return exit.join();
        }

        @Override
        public void destroy() {
            exit.complete(1);
        }

        @Override
        public void close() throws IOException {
            destroy();
            input.close();
            frames.close();
            lines.close();
            reports.close();
            tracer.close();
        }
    }
}
