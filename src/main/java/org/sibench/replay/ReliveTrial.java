package org.sibench.replay;

import static org.sibench.config.ConfigValues.*;

import com.google.gson.Gson;
import com.google.protobuf.ByteString;
import io.grpc.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.DigestOutputStream;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.sibench.adapters.*;
import org.sibench.adapters.proto.*;
import org.sibench.config.Digests;

/** One dedicated diagnostic attempt with a common synchronous baseline. */
public record ReliveTrial(
        WriterPhase phase,
        int port,
        int timeoutMs,
        long seed,
        int oneIn,
        int capacity,
        int lanes,
        int drainSeconds,
        int slowAckMs,
        int slowLimit) {
    public ReliveTrial {
        require(
                port > 0 && port <= 65535 && timeoutMs > 0 && oneIn > 0 && drainSeconds > 0,
                "Invalid probe endpoint or timing");
        require(
                lanes > 0 && lanes <= 64 && capacity >= lanes && capacity <= 65536,
                "Invalid probe capacity");
        require(
                slowAckMs >= 0 && slowLimit >= 0 && (slowAckMs == 0) == (slowLimit == 0),
                "Set both slow-ACK controls or neither");
        require(
                phase.asyncBatchRows() == 0 || phase.replayWaitUs() == 0,
                "Async trial requires zero replay wait");
    }

    public static ReliveTrial read(Path path) throws IOException {
        var m = parse(Files.readString(path));
        requireKeys(
                m,
                Set.of(
                        "attempt",
                        "writers",
                        "load_wait_us",
                        "replay_wait_us",
                        "target_requests",
                        "async_batch_rows",
                        "reader_port",
                        "timeout_ms",
                        "seed",
                        "one_in",
                        "capacity",
                        "lanes",
                        "drain_seconds",
                        "slow_ack_ms",
                        "slow_limit"),
                "Relive trial");
        String token = string(m, "attempt");
        var id = UUID.fromString(token);
        require(id.toString().equalsIgnoreCase(token), "Invalid attempt UUID");
        var phase =
                new WriterPhase(
                        id,
                        number(m, "writers"),
                        number(m, "load_wait_us"),
                        number(m, "replay_wait_us"),
                        number(m, "target_requests"),
                        number(m, "async_batch_rows"));
        return new ReliveTrial(
                phase,
                number(m, "reader_port"),
                number(m, "timeout_ms"),
                integer(m, "seed"),
                number(m, "one_in"),
                number(m, "capacity"),
                number(m, "lanes"),
                number(m, "drain_seconds"),
                number(m, "slow_ack_ms"),
                number(m, "slow_limit"));
    }

    private static int number(Map<String, Object> m, String key) {
        return Math.toIntExact(integer(m, key));
    }

    public IndexBackend open(ServiceConfig service) throws IOException {
        require(
                service.adapter().equals("relive") && service.asyncBatchRows() == 0,
                "Trial needs a synchronous Relive service configuration");
        return ReliveBackend.phased(service.client(), service.clients(), service.value(), phase);
    }

    public Map<String, Object> replay(
            Path input, ReplayConfig config, ServiceTarget target, Path report) throws IOException {
        var path = report.resolveSibling(report.getFileName() + ".probes.jsonl");
        var channel =
                ManagedChannelBuilder.forAddress("127.0.0.1", port)
                        .usePlaintext()
                        .disableRetry()
                        .build();
        var digest = Digests.digest();
        try (var sink =
                new BufferedWriter(
                        new OutputStreamWriter(
                                new DigestOutputStream(
                                        Files.newOutputStream(path, StandardOpenOption.CREATE_NEW),
                                        digest),
                                StandardCharsets.UTF_8))) {
            var stub = FirstReadGrpc.newBlockingStub(channel);
            var attempt = ReaderAttempt.newBuilder().setAttempt(phase.attempt().toString()).build();
            var session = ready(stub, attempt, timeoutMs);
            if (!attempt.getAttempt().equals(session.getAttempt())
                    || session.getReaderId().isBlank())
                throw new IOException("Independent reader identity mismatch");
            var gson = new Gson();
            sink.write(gson.toJson(Map.of("trial", this, "readerId", session.getReaderId())));
            sink.newLine();
            sink.flush();
            var plan =
                    new WriteProbes.Plan(
                            seed,
                            oneIn,
                            capacity,
                            drainSeconds,
                            (key, ts) -> query(stub, session, key, ts, timeoutMs),
                            new WriteProbes.Sink() {
                                public void record(WriteProbes.Observation observation)
                                        throws IOException {
                                    String line = gson.toJson(observation);
                                    synchronized (sink) {
                                        sink.write(line);
                                        sink.newLine();
                                    }
                                }

                                public Optional<String> seal() throws IOException {
                                    sink.flush();
                                    return Optional.of(HexFormat.of().formatHex(digest.digest()));
                                }
                            },
                            lanes,
                            slowAckMs,
                            slowLimit,
                            () -> {
                                // Ordinary post-baseline ready check warms layout and baseline
                                // active segments before workload probes start, and verifies
                                // the reader kept the exact same session identity.
                                var warmed = ready(stub, attempt, timeoutMs);
                                if (!session.equals(warmed))
                                    throw new IOException(
                                            "Independent reader session changed before workload");
                            });
            return ServiceReplay.run(input, config, target, report, plan, phase);
        } finally {
            channel.shutdownNow();
        }
    }

    static ReaderAttempt ready(
            FirstReadGrpc.FirstReadBlockingStub stub, ReaderAttempt attempt, int timeoutMs)
            throws IOException {
        try {
            return stub.withDeadlineAfter(Math.max(timeoutMs, 30_000), TimeUnit.MILLISECONDS)
                    .ready(attempt);
        } catch (StatusRuntimeException e) {
            throw new IOException("Independent reader ready failed", e);
        }
    }

    static WriteProbes.Answer query(
            FirstReadGrpc.FirstReadBlockingStub stub,
            ReaderAttempt session,
            ByteString key,
            long ts,
            int timeoutMs)
            throws IOException {
        var request =
                VersionQuery.newBuilder().setSession(session).setKey(key).setSnapshot(ts).build();
        try {
            var answer = stub.withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS).read(request);
            if (!answer.getSession().equals(session)
                    || !answer.hasKey()
                    || !answer.hasVersion()
                    || !(answer.hasValue() || answer.getTombstone()))
                throw new IOException("Incomplete or stale reader response");
            return new WriteProbes.Answer(
                    answer.getKey(), answer.getVersion(), answer.getValue(), answer.getTombstone());
        } catch (StatusRuntimeException e) {
            throw new IOException("First read failed", e);
        }
    }
}
