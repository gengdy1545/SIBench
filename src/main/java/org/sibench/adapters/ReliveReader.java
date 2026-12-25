package org.sibench.adapters;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.*;
import org.relive.Protocol;
import org.relive.ReliveClient;
import org.relive.ReliveClientConfig;
import org.sibench.adapters.proto.*;

/** A long-lived reader behind a verified tunnel. No catalog creation, binding or writer. */
public final class ReliveReader extends FirstReadGrpc.FirstReadImplBase {
    @FunctionalInterface
    interface Lookup {
        Protocol.Entry get(String key, long snapshot) throws IOException;
    }

    @FunctionalInterface
    interface Warmup {
        void warm() throws IOException;
    }

    private final ReaderAttempt session;
    private final Lookup lookup;
    private final Warmup warmup;

    ReliveReader(UUID attempt, Lookup lookup) {
        this(attempt, lookup, () -> {});
    }

    ReliveReader(UUID attempt, Lookup lookup, Warmup warmup) {
        this.lookup = lookup;
        this.warmup = warmup;
        session =
                ReaderAttempt.newBuilder()
                        .setAttempt(attempt.toString())
                        .setReaderId(UUID.randomUUID().toString())
                        .build();
    }

    @Override
    public void ready(ReaderAttempt request, StreamObserver<ReaderAttempt> out) {
        if (!request.getAttempt().equals(session.getAttempt())
                || !request.getReaderId().isEmpty()) {
            out.onError(Status.FAILED_PRECONDITION.asRuntimeException());
            return;
        }
        try {
            warmup.warm();
        } catch (IOException | RuntimeException failure) {
            out.onError(
                    Status.INTERNAL
                            .withDescription(failure.getMessage())
                            .withCause(failure)
                            .asRuntimeException());
            return;
        }
        out.onNext(session);
        out.onCompleted();
    }

    @Override
    public void read(VersionQuery request, StreamObserver<VersionAnswer> out) {
        if (!session.equals(request.getSession()) || request.getSnapshot() < 0) {
            out.onError(Status.FAILED_PRECONDITION.asRuntimeException());
            return;
        }
        try {
            var entry =
                    lookup.get(ReliveBackend.encodeKey(request.getKey()), request.getSnapshot());
            if (entry == null) {
                out.onError(Status.NOT_FOUND.asRuntimeException());
                return;
            }
            var answer =
                    VersionAnswer.newBuilder()
                            .setSession(session)
                            .setKey(ByteString.copyFrom(ReliveBackend.decodeKey(entry.key())))
                            .setVersion(entry.ts());
            if (entry.value() == null) answer.setTombstone(true);
            else answer.setValue(ByteString.copyFrom(HexFormat.of().parseHex(entry.value())));
            out.onNext(answer.build());
            out.onCompleted();
        } catch (IOException | RuntimeException failure) {
            out.onError(
                    Status.INTERNAL
                            .withDescription(failure.getMessage())
                            .withCause(failure)
                            .asRuntimeException());
        }
    }

    public static void serve(Path yaml, UUID attempt, int port, int lanes) throws Exception {
        var config = ReliveClientConfig.load(yaml);
        if (config.shards().size() != 1) throw new IOException("Single shard required");
        String shard = config.shards().get(0);
        var reader = ReliveClient.openReader(config);
        var pool =
                new ThreadPoolExecutor(
                        lanes, lanes, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(lanes));
        var server =
                NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", port))
                        .executor(pool)
                        .maxConcurrentCallsPerConnection(lanes)
                        .addService(
                                new ReliveReader(
                                        attempt,
                                        (key, ts) -> reader.readVersion(shard, key, ts),
                                        () -> reader.readVersion(shard, "00", 0L)))
                        .build();
        var stop =
                new Thread(
                        () -> {
                            server.shutdownNow();
                            pool.shutdown();
                            try {
                                if (pool.awaitTermination(30, TimeUnit.SECONDS)) reader.close();
                                else System.err.println("Reader shutdown incomplete");
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        },
                        "relive-reader-stop");
        Runtime.getRuntime().addShutdownHook(stop);
        try {
            server.start();
            server.awaitTermination();
        } finally {
            try {
                if (Runtime.getRuntime().removeShutdownHook(stop)) stop.run();
            } catch (IllegalStateException closing) {
                /* Shutdown hook already owns the reader. */
            }
        }
    }
}
