package org.sibench.replay;

import static org.junit.Assert.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;
import org.sibench.adapters.proto.TraceRecord;
import org.sibench.adapters.proto.TraceTransaction;
import org.sibench.trace.IndexOperationTrace;

public class TracePrefetchTest {
    private static IndexOperationTrace.Operation operation(long version) {
        return IndexOperationTrace.transaction(
                0, IndexOperationTrace.TRANSACTION_BEGIN, version, version, 0);
    }

    @Test(timeout = 10000)
    public void preservesStoredRecordsOrderAndCallerThreadWithBoundedReadAhead() throws Exception {
        var produced = new AtomicInteger();
        var ahead = new CountDownLatch(1);
        var reader = new AtomicReference<Thread>();
        var caller = Thread.currentThread();
        var received = new ArrayList<Long>();
        var record =
                TraceRecord.newBuilder()
                        .setTransaction(TraceTransaction.newBuilder().setCommitVersion(1))
                        .build();
        long count =
                TracePrefetch.read(
                        consumer -> {
                            reader.set(Thread.currentThread());
                            for (int i = 1; i <= 10000; i++) {
                                produced.incrementAndGet();
                                if (i == 769) ahead.countDown();
                                if (i == 1) consumer.accept(record, List.of(operation(i)));
                                else consumer.accept(operation(i));
                            }
                            return 123; // The source's primitive count need not equal its semantic
                            // notifications.
                        },
                        new IndexOperationTrace.Consumer() {
                            public void accept(IndexOperationTrace.Operation operation)
                                    throws IOException {
                                assertSame(caller, Thread.currentThread());
                                if (received.isEmpty()) {
                                    try {
                                        assertTrue(ahead.await(2, TimeUnit.SECONDS));
                                    } catch (InterruptedException error) {
                                        throw new IOException(error);
                                    }
                                    assertTrue(
                                            "Read ahead must remain bounded while dispatch is stopped",
                                            produced.get() <= 1025);
                                }
                                received.add(operation.version());
                            }

                            public void accept(
                                    TraceRecord stored, List<IndexOperationTrace.Operation> views)
                                    throws IOException {
                                assertSame(record, stored);
                                assertEquals(1, views.size());
                                accept(views.get(0));
                            }
                        });
        assertEquals(123, count);
        assertEquals(10000, received.size());
        for (int i = 0; i < received.size(); i++) assertEquals(i + 1L, received.get(i).longValue());
        assertNotSame(caller, reader.get());
        assertFalse(reader.get().isAlive());
    }

    @Test(timeout = 10000)
    public void inputFailureFollowsValidRecordsAndCannotTurnIntoSuccess() {
        var expected = new IOException("corrupt final block");
        var received = new ArrayList<Long>();
        var failure =
                assertThrows(
                        IOException.class,
                        () ->
                                TracePrefetch.read(
                                        consumer -> {
                                            consumer.accept(operation(1));
                                            consumer.accept(operation(2));
                                            Thread.currentThread().interrupt();
                                            throw expected;
                                        },
                                        operation -> received.add(operation.version())));
        assertSame(expected, failure);
        assertEquals(List.of(1L, 2L), received);
        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test(timeout = 10000)
    public void consumerFailureStopsAReaderBlockedByBackpressure() {
        var expected = new IOException("dependent write failed");
        var stopped = new AtomicBoolean();
        var reader = new AtomicReference<Thread>();
        var failure =
                assertThrows(
                        IOException.class,
                        () ->
                                TracePrefetch.read(
                                        consumer -> {
                                            reader.set(Thread.currentThread());
                                            try {
                                                for (long i = 1; ; i++)
                                                    consumer.accept(operation(i));
                                            } finally {
                                                stopped.set(true);
                                            }
                                        },
                                        operation -> {
                                            throw expected;
                                        }));
        assertSame(expected, failure);
        assertTrue(stopped.get());
        assertFalse(reader.get().isAlive());
    }

    @Test(timeout = 5000)
    public void admissionStopCancelsAReaderEvenWhenNoRecordIsReady() throws Exception {
        var exited = new AtomicBoolean();
        var started = new AtomicBoolean();
        long count =
                TracePrefetch.read(
                        consumer -> {
                            started.set(true);
                            try {
                                new CountDownLatch(1).await();
                            } catch (InterruptedException error) {
                                Thread.currentThread().interrupt();
                            } finally {
                                exited.set(true);
                            }
                            return 0;
                        },
                        operation -> fail("No record is ready"),
                        () -> !started.get(),
                        new ReplayWindow(new ReplayConfig.WorkloadLimit(1, 1), System::nanoTime));
        assertEquals(-1, count);
        assertTrue(exited.get());
    }

    @Test(timeout = 10000)
    public void interruptedConsumerCancelsAndJoinsItsReaderBeforeReturning() throws Exception {
        var started = new CountDownLatch(1);
        var stopped = new AtomicBoolean();
        var interrupted = new AtomicBoolean();
        var failure = new AtomicReference<Throwable>();
        var reader = new AtomicReference<Thread>();
        var caller =
                new Thread(
                        () -> {
                            try {
                                TracePrefetch.read(
                                        consumer -> {
                                            reader.set(Thread.currentThread());
                                            started.countDown();
                                            try {
                                                new CountDownLatch(1).await();
                                            } catch (InterruptedException error) {
                                                throw new IOException(error);
                                            } finally {
                                                stopped.set(true);
                                            }
                                            return 0;
                                        },
                                        operation -> fail("No records expected"));
                            } catch (Throwable error) {
                                failure.set(error);
                            }
                            interrupted.set(Thread.currentThread().isInterrupted());
                        });
        caller.start();
        assertTrue(started.await(2, TimeUnit.SECONDS));
        caller.interrupt();
        caller.join(3000);
        assertFalse(caller.isAlive());
        assertTrue(failure.get() instanceof IOException);
        assertTrue(interrupted.get());
        assertTrue(stopped.get());
        assertFalse(reader.get().isAlive());
    }
}
