package org.sibench.adapters;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import io.grpc.*;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.relive.Protocol;
import org.sibench.adapters.proto.*;

public class ReliveReaderTest {
    @Test(timeout = 20000)
    public void readerReturnsStoredVersionsAndRejectsMismatchedSessions() throws Exception {
        var calls = new AtomicInteger();
        var id = UUID.randomUUID();
        var server =
                io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                                new java.net.InetSocketAddress("127.0.0.1", 0))
                        .addService(
                                new ReliveReader(
                                        id,
                                        (key, ts) -> {
                                            calls.incrementAndGet();
                                            assertEquals("0000ff", key);
                                            if (ts < 10) return null;
                                            return ts < 20
                                                    ? new Protocol.Entry(key, 10, "")
                                                    : new Protocol.Entry(key, 20, null);
                                        }))
                        .build()
                        .start();
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                        .usePlaintext()
                        .disableRetry()
                        .build();
        try {
            var client =
                    FirstReadGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            assertThrows(
                    StatusRuntimeException.class,
                    () -> client.ready(ReaderAttempt.getDefaultInstance()));
            var session =
                    client.ready(ReaderAttempt.newBuilder().setAttempt(id.toString()).build());
            var key = ByteString.copyFrom(new byte[] {0, -1});
            var query =
                    VersionQuery.newBuilder()
                            .setKey(key)
                            .setSession(session)
                            .setSnapshot(24)
                            .build();
            assertThrows(
                    StatusRuntimeException.class,
                    () ->
                            client.read(
                                    query.toBuilder()
                                            .setSession(
                                                    session.toBuilder().setReaderId("replacement"))
                                            .build()));
            assertEquals(0, calls.get());
            var del = client.read(query);
            assertEquals(session, del.getSession());
            assertEquals(20, del.getVersion());
            assertEquals(key, del.getKey());
            assertTrue(del.getTombstone());
            var value = client.read(query.toBuilder().setSnapshot(15).build());
            assertEquals(10, value.getVersion());
            assertTrue(value.hasValue());
            assertTrue(value.getValue().isEmpty());
            assertEquals(
                    Status.Code.NOT_FOUND,
                    assertThrows(
                                    StatusRuntimeException.class,
                                    () -> client.read(query.toBuilder().setSnapshot(1).build()))
                            .getStatus()
                            .getCode());
            assertEquals(3, calls.get());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test(timeout = 20000)
    public void readyInvokesWarmupAndKeepsSameSessionAcrossRepeatCalls() throws Exception {
        var warms = new AtomicInteger();
        var id = UUID.randomUUID();
        var server =
                io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                                new java.net.InetSocketAddress("127.0.0.1", 0))
                        .addService(new ReliveReader(id, (k, ts) -> null, warms::incrementAndGet))
                        .build()
                        .start();
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                        .usePlaintext()
                        .disableRetry()
                        .build();
        try {
            var client =
                    FirstReadGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            var wrong = ReaderAttempt.newBuilder().setAttempt(UUID.randomUUID().toString()).build();
            var bad = assertThrows(StatusRuntimeException.class, () -> client.ready(wrong));
            assertEquals(Status.Code.FAILED_PRECONDITION, bad.getStatus().getCode());
            assertEquals(0, warms.get());
            var req = ReaderAttempt.newBuilder().setAttempt(id.toString()).build();
            var s1 = client.ready(req);
            var s2 = client.ready(req);
            assertEquals(s1, s2);
            assertEquals(2, warms.get());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test(timeout = 20000)
    public void readyWarmupFailurePropagatesInternalStatusWithDescription() throws Exception {
        var id = UUID.randomUUID();
        var server =
                io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                                new java.net.InetSocketAddress("127.0.0.1", 0))
                        .addService(
                                new ReliveReader(
                                        id,
                                        (k, ts) -> null,
                                        () -> {
                                            throw new java.io.IOException("cold mount unavailable");
                                        }))
                        .build()
                        .start();
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                        .usePlaintext()
                        .disableRetry()
                        .build();
        try {
            var client =
                    FirstReadGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            var req = ReaderAttempt.newBuilder().setAttempt(id.toString()).build();
            var failure = assertThrows(StatusRuntimeException.class, () -> client.ready(req));
            assertEquals(Status.Code.INTERNAL, failure.getStatus().getCode());
            assertEquals("cold mount unavailable", failure.getStatus().getDescription());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test(timeout = 20000)
    public void readFailurePropagatesInternalStatusWithDescription() throws Exception {
        var id = UUID.randomUUID();
        var server =
                io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forAddress(
                                new java.net.InetSocketAddress("127.0.0.1", 0))
                        .addService(
                                new ReliveReader(
                                        id,
                                        (k, ts) -> {
                                            throw new java.io.IOException(
                                                    "sealed segment read failed");
                                        }))
                        .build()
                        .start();
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                        .usePlaintext()
                        .disableRetry()
                        .build();
        try {
            var client =
                    FirstReadGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
            var session =
                    client.ready(ReaderAttempt.newBuilder().setAttempt(id.toString()).build());
            var query =
                    VersionQuery.newBuilder()
                            .setSession(session)
                            .setKey(ByteString.copyFromUtf8("k"))
                            .setSnapshot(1)
                            .build();
            var failure = assertThrows(StatusRuntimeException.class, () -> client.read(query));
            assertEquals(Status.Code.INTERNAL, failure.getStatus().getCode());
            assertEquals("sealed segment read failed", failure.getStatus().getDescription());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
