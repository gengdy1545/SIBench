package org.sibench.replay;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.io.*;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.IndexResponse;
import org.sibench.adapters.IndexStatus;
import org.sibench.adapters.IndexTestSupport;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexKey;
import org.sibench.trace.IndexOperationTrace;

public class DriverCapacityCheckTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void prefixPreservesStoredRequestsAndEndsAfterTheWholeTransaction() throws Exception {
        var first =
                IndexOperationTrace.write(
                                1,
                                IndexOperationTrace.UPSERT,
                                1,
                                0,
                                IndexKey.ofInt(1),
                                10,
                                10,
                                1,
                                101)
                        .withTransaction(10, 1)
                        .withWorkUnitId(1)
                        .withExpansion(0, 1);
        var second =
                IndexOperationTrace.write(
                                2,
                                IndexOperationTrace.UPSERT,
                                1,
                                0,
                                IndexKey.ofInt(2),
                                10,
                                10,
                                2,
                                102)
                        .withTransaction(10, 2)
                        .withWorkUnitId(1)
                        .withExpansion(0, 1);
        Path trace =
                IndexTestSupport.trace(
                        temporary.newFolder().toPath(),
                        2,
                        1,
                        List.of(
                                IndexOperationTrace.transaction(
                                        0, IndexOperationTrace.TRANSACTION_BEGIN, 10, 10, 0),
                                first,
                                second,
                                IndexOperationTrace.transaction(
                                        0, IndexOperationTrace.TRANSACTION_COMMIT, 10, 10, 2)));
        var stored = new java.util.ArrayList<TraceRecord>();
        var boundaries = new java.util.ArrayList<IndexOperationTrace.Operation>();
        DriverCapacityCheck.prefix(
                trace,
                4,
                new IndexOperationTrace.Consumer() {
                    public void accept(IndexOperationTrace.Operation operation) {
                        boundaries.add(operation);
                    }

                    public void accept(
                            TraceRecord record, List<IndexOperationTrace.Operation> views) {
                        stored.add(record);
                    }
                });
        assertEquals(3, stored.size());
        assertEquals(
                101,
                stored.get(1).getOperation().getPut().getValue().asReadOnlyByteBuffer().getLong());
        assertEquals(
                102,
                stored.get(2).getOperation().getPut().getValue().asReadOnlyByteBuffer().getLong());
        assertEquals(1, boundaries.size());
        assertEquals(IndexOperationTrace.TRANSACTION_COMMIT, boundaries.get(0).kind());
        assertThrows(
                IOException.class, () -> DriverCapacityCheck.prefix(trace, 2, operation -> {}));
    }

    @Test
    public void fixtureMatchesWholeBatchesAndChecksBindingWithoutReadingFiles() throws Exception {
        var first =
                Mutation.newBuilder()
                        .setPut(
                                PutRequest.newBuilder()
                                        .setKey(ByteString.copyFromUtf8("a"))
                                        .setTs(10)
                                        .setValue(ByteString.copyFromUtf8("one")))
                        .build();
        var second =
                Mutation.newBuilder()
                        .setDelete(
                                DeleteRequest.newBuilder()
                                        .setKey(ByteString.copyFromUtf8("b"))
                                        .setTs(10))
                        .build();
        var batch = WriteBatchRequest.newBuilder().addMutations(first).addMutations(second).build();
        var backend =
                new DriverCapacityCheck.RecordedBackend(
                        temporary.getRoot().toPath().resolve("not-on-disk"),
                        "expected",
                        Map.of(batch, List.of(IndexResponse.ok(List.of()))));
        backend.bind("expected");
        backend.writeBatch(List.of(first, second));
        assertThrows(IOException.class, () -> backend.bind("different"));
        assertThrows(IOException.class, () -> backend.write(first));
        assertThrows(IOException.class, () -> backend.writeBatch(List.of(first)));
        assertThrows(IOException.class, () -> backend.writeBatch(List.of(second, first)));
        var changed = first.toBuilder().setPut(first.getPut().toBuilder().setTs(11)).build();
        assertThrows(IOException.class, () -> backend.writeBatch(List.of(changed, second)));
    }

    @Test
    public void fixtureRequestsRetainTheirRpcTypeAndRejectTraceRecords() throws Exception {
        var requests =
                List.of(
                        org.sibench.adapters.proto.GetRequest.getDefaultInstance(),
                        org.sibench.adapters.proto.PutRequest.getDefaultInstance(),
                        org.sibench.adapters.proto.DeleteRequest.getDefaultInstance(),
                        org.sibench.adapters.proto.ScanRequest.getDefaultInstance(),
                        org.sibench.adapters.proto.WriteBatchRequest.getDefaultInstance());
        var bytes = new ByteArrayOutputStream();
        for (var request : requests) com.google.protobuf.Any.pack(request).writeDelimitedTo(bytes);
        var input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        for (var request : requests) assertEquals(request, DriverCapacityCheck.readRequest(input));
        assertThrows(IOException.class, () -> DriverCapacityCheck.readRequest(input));
        bytes.reset();
        com.google.protobuf.Any.pack(org.sibench.adapters.proto.TraceRecord.getDefaultInstance())
                .writeDelimitedTo(bytes);
        assertThrows(
                IOException.class,
                () ->
                        DriverCapacityCheck.readRequest(
                                new DataInputStream(
                                        new ByteArrayInputStream(bytes.toByteArray()))));
    }

    @Test
    public void fixturePreservesEmptyValuesDuplicatesAndCompletion() throws Exception {
        var values =
                List.of(
                        ByteString.EMPTY,
                        ByteString.copyFrom(new byte[] {0, (byte) 0xff}),
                        ByteString.EMPTY);
        var chunk = new IndexResponse(IndexStatus.OK, "", values, true);
        var bytes = new ByteArrayOutputStream();
        var output = new DataOutputStream(bytes);
        DriverCapacityCheck.writeResponse(output, chunk);
        DriverCapacityCheck.writeResponse(output, IndexResponse.ok(List.of()));
        assertArrayEquals(
                new byte[] {1, 8, 10, 0, 10, 2, 0, (byte) 0xff, 10, 0, 0, 0}, bytes.toByteArray());
        var input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        assertEquals(chunk, DriverCapacityCheck.readResponse(input));
        assertEquals(IndexResponse.ok(List.of()), DriverCapacityCheck.readResponse(input));
        assertEquals(-1, input.read());
    }

    @Test
    public void fixtureRejectsFailuresTruncationAndUnknownFields() throws Exception {
        for (var status : List.of(IndexStatus.INVALID, IndexStatus.UNAVAILABLE))
            assertThrows(
                    IOException.class,
                    () ->
                            DriverCapacityCheck.writeResponse(
                                    new DataOutputStream(new ByteArrayOutputStream()),
                                    IndexResponse.error(status, "failed")));
        for (var bytes :
                List.of(
                        new byte[0],
                        new byte[] {1},
                        new byte[] {1, 3, 10, 2, 1},
                        new byte[] {0, 2, 16, 1}))
            assertThrows(
                    IOException.class,
                    () ->
                            DriverCapacityCheck.readResponse(
                                    new DataInputStream(new ByteArrayInputStream(bytes))));
    }
}
