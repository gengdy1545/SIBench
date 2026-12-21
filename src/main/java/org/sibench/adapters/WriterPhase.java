package org.sibench.adapters;

import io.grpc.Context;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.relive.AsyncWriter;
import org.sibench.adapters.proto.*;

/**
 * One dedicated deployment per attempt. The runner and the server agree on the plan before load.
 */
public record WriterPhase(
        UUID attempt,
        int writers,
        int loadWaitUs,
        int replayWaitUs,
        int targetRequests,
        int asyncBatchRows) {
    public WriterPhase(
            UUID attempt, int writers, int loadWaitUs, int replayWaitUs, int targetRequests) {
        this(attempt, writers, loadWaitUs, replayWaitUs, targetRequests, 0);
    }

    public WriterPhase {
        if (attempt == null
                || writers < 1
                || loadWaitUs < 0
                || replayWaitUs < 0
                || targetRequests < 2
                || asyncBatchRows < 0
                || asyncBatchRows > AsyncWriter.CAPACITY)
            throw new IllegalArgumentException("Invalid writer phase");
    }

    public static final Metadata.Key<String> ADMISSION =
            Metadata.Key.of("sibench-admission", Metadata.ASCII_STRING_MARSHALLER);
    static final Context.Key<String> CALL = Context.key("sibench-admission");

    public WorkloadRequest request(String binding, String baselineSha256) {
        if (binding == null || binding.isBlank() || !baselineSha256.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("Missing baseline identity");
        return WorkloadRequest.newBuilder()
                .setAttempt(attempt.toString())
                .setBinding(binding)
                .setBaselineSha256(baselineSha256)
                .setWriters(writers)
                .setLoadWaitUs(loadWaitUs)
                .setReplayWaitUs(replayWaitUs)
                .setTargetRequests(targetRequests)
                .setAsyncBatchRows(asyncBatchRows)
                .build();
    }

    /** Both endpoints check the response. An omitted zero must not count as an acknowledgement. */
    public static List<Map<String, Object>> verify(WorkloadRequest request, WorkloadReady ready)
            throws IOException {
        if (!request.equals(ready.getRequest())
                || !request.hasAsyncBatchRows()
                || ready.getAdmission().isBlank()
                || ready.getAdmission().equals(request.getAttempt())
                || ready.getConfirmationsCount() != request.getWriters())
            throw new IOException("Stale or incomplete writer transition");
        var ids = new HashSet<String>();
        var result = new ArrayList<Map<String, Object>>();
        for (var writer : ready.getConfirmationsList()) {
            if (writer.getWriterId().isBlank()
                    || !ids.add(writer.getWriterId())
                    || !writer.hasPreviousWaitUs()
                    || !writer.hasEffectiveWaitUs()
                    || !writer.hasAsyncBatchRows()
                    || writer.getAsyncBatchRows() != request.getAsyncBatchRows()
                    || writer.getPreviousWaitUs() != request.getLoadWaitUs()
                    || writer.getEffectiveWaitUs() != request.getReplayWaitUs()
                    || writer.getTargetRequests() != request.getTargetRequests())
                throw new IOException("Missing, duplicate or mismatched writer confirmation");
            result.add(
                    Map.of(
                            "writer_id", writer.getWriterId(),
                            "previous_wait_us", writer.getPreviousWaitUs(),
                            "effective_wait_us", writer.getEffectiveWaitUs(),
                            "target_requests", writer.getTargetRequests(),
                            "async_batch_rows", writer.getAsyncBatchRows()));
        }
        return List.copyOf(result);
    }

    /** Only a dedicated server with a phase plan registers this control. No automatic retries. */
    ReplayControlGrpc.ReplayControlImplBase service(IndexExecutor executor) {
        return new ReplayControlGrpc.ReplayControlImplBase() {
            @Override
            public void beginWorkload(WorkloadRequest input, StreamObserver<WorkloadReady> out) {
                try {
                    if (!input.equals(request(input.getBinding(), input.getBaselineSha256())))
                        throw new IOException("Writer phase differs from server plan");
                    out.onNext(executor.beginWorkload(input));
                    out.onCompleted();
                } catch (IOException | RuntimeException failure) {
                    out.onError(
                            Status.FAILED_PRECONDITION
                                    .withDescription(failure.getMessage())
                                    .asRuntimeException());
                }
            }
        };
    }
}
