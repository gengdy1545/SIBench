package org.sibench.replay;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.*;

public class ReliveTrialTest {
    @Rule public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void trialIsExplicitAndRejectsUnboundedOrConflictingSettings() throws Exception {
        var file = folder.newFile().toPath();
        String yaml =
                """
                attempt: 12345678-1234-1234-1234-123456789abc
                writers: 8
                load_wait_us: 1000
                replay_wait_us: 0
                target_requests: 4
                async_batch_rows: 8
                reader_port: 14432
                timeout_ms: 2000
                seed: 77
                one_in: 2
                capacity: 128
                lanes: 4
                drain_seconds: 15
                slow_ack_ms: 40
                slow_limit: 20
                """;
        Files.writeString(file, yaml);
        var trial = ReliveTrial.read(file);
        assertEquals(8, trial.phase().asyncBatchRows());
        assertEquals(4, trial.lanes());
        for (String invalid :
                new String[] {
                    yaml + "extra: true",
                    yaml.replace("replay_wait_us: 0", "replay_wait_us: 1"),
                    yaml.replace("capacity: 128", "capacity: 2"),
                    yaml.replace("slow_limit: 20", "slow_limit: 0"),
                    yaml.replace("lanes: 4", "lanes: 0"),
                    yaml.replace("seed: 77", "")
                }) {
            Files.writeString(file, invalid);
            assertThrows(IllegalArgumentException.class, () -> ReliveTrial.read(file));
        }
    }

    @Test(timeout = 20000)
    public void partialAndReplacedReaderResponsesAreNeverRetried() throws Exception {
        var calls = new AtomicInteger();
        var session = ReaderAttempt.newBuilder().setAttempt("id").setReaderId("reader").build();
        var server =
                NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                        .addService(
                                new FirstReadGrpc.FirstReadImplBase() {
                                    @Override
                                    public void read(
                                            VersionQuery query, StreamObserver<VersionAnswer> out) {
                                        var answer =
                                                VersionAnswer.newBuilder()
                                                        .setSession(session)
                                                        .setKey(query.getKey())
                                                        .setVersion(10)
                                                        .setTombstone(true);
                                        switch (calls.incrementAndGet()) {
                                            case 1 -> answer.clearVersion();
                                            case 2 ->
                                                    answer.setSession(
                                                            session.toBuilder()
                                                                    .setReaderId("other"));
                                            case 3 -> answer.clearState();
                                            case 4 -> answer.clearKey();
                                            default -> {}
                                        }
                                        out.onNext(answer.build());
                                        out.onCompleted();
                                    }
                                })
                        .build()
                        .start();
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                        .usePlaintext()
                        .disableRetry()
                        .build();
        try {
            var stub = FirstReadGrpc.newBlockingStub(channel);
            for (int i = 1; i <= 4; i++) {
                assertThrows(
                        IOException.class,
                        () -> ReliveTrial.query(stub, session, ByteString.EMPTY, 11, 3000));
                assertEquals(i, calls.get());
            }
            var answer = ReliveTrial.query(stub, session, ByteString.EMPTY, 11, 3000);
            assertEquals(10, answer.version());
            assertTrue(answer.tombstone());
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
