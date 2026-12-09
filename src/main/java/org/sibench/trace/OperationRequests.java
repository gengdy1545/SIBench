package org.sibench.trace;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexOperationTrace.Operation;

/** The service requests a Trace stores for its operations; Put values use the selected encoding. */
public final class OperationRequests {
    private OperationRequests() {}

    /** Encodes one data operation or ungrouped search. */
    public static Message request(Operation operation, ValueKind valueKind) throws IOException {
        if (operation.grouped()) throw new IOException("Grouped queries require member metadata");
        if (operation.kind() == IndexOperationTrace.SEARCH) return query(operation, valueKind);
        var key =
                new IndexEntry(
                                operation.table(),
                                operation.index(),
                                operation.indexedValue(),
                                operation.key())
                        .bytes();
        if (operation.kind() == IndexOperationTrace.LOGICAL_DELETE)
            return DeleteRequest.newBuilder().setKey(key).setTs(operation.version()).build();
        if (operation.kind() != IndexOperationTrace.INSERT
                && operation.kind() != IndexOperationTrace.UPSERT)
            throw new IOException("Not a data operation");
        return PutRequest.newBuilder()
                .setKey(key)
                .setTs(operation.version())
                .setValue(value(operation, valueKind))
                .build();
    }

    /** Encodes a complete source query group. */
    public static ReadGroup group(List<Operation> members, ValueKind valueKind) throws IOException {
        Operation first = members.get(0);
        if (members.size() != first.expansionSize())
            throw new IOException("Incomplete query group");
        var group =
                ReadGroup.newBuilder()
                        .setCombineMode(
                                (first.flags() & IndexOperationTrace.INTERSECT_GROUP) != 0
                                        ? ReadGroup.CombineMode.INTERSECTION
                                        : ReadGroup.CombineMode.UNION);
        for (var member : members) {
            var request = query(member, valueKind);
            var read = ReadRequest.newBuilder();
            if (request instanceof GetRequest get) read.setGet(get);
            else read.setScan((ScanRequest) request);
            read.addAllLocalLocators(localLocators(member));
            group.addRequests(read);
        }
        return group.build();
    }

    public static Message read(ReadRequest read) throws IOException {
        if (read.hasGet()) return read.getGet();
        if (read.hasScan()) return read.getScan();
        throw new IOException("Missing query member");
    }

    public static List<ByteString> localLocators(Operation operation) {
        return operation.localWrites().stream()
                .map(
                        write ->
                                write.kind() == IndexOperationTrace.LOGICAL_DELETE
                                                || write.file() == 0 && write.position() == 0
                                        ? ByteString.EMPTY
                                        : IndexEntry.locator(write.file(), write.position()))
                .toList();
    }

    public static ByteString value(Operation operation, ValueKind valueKind) {
        return valueKind == ValueKind.ROW_ID
                ? IndexEntry.rowId(operation.rowId())
                : IndexEntry.locator(operation.file(), operation.position());
    }

    private static List<Mutation> localWrites(Operation operation, ValueKind valueKind)
            throws IOException {
        var writes = new ArrayList<Mutation>();
        for (var local : operation.localWrites()) {
            var request = request(local, valueKind);
            var write = Mutation.newBuilder();
            if (request instanceof PutRequest put) write.setPut(put);
            else write.setDelete((DeleteRequest) request);
            writes.add(write.build());
        }
        return writes;
    }

    private static Message query(Operation operation, ValueKind valueKind) throws IOException {
        if ((operation.flags() & IndexOperationTrace.TRANSACTION_LOCAL_SEARCH) != 0)
            throw new IOException("Transaction-local read cannot reach the service");
        boolean exact =
                operation.range().point() && (operation.index() == 0 || operation.key() != null);
        if (exact) {
            var key =
                    new IndexEntry(
                                    operation.table(),
                                    operation.index(),
                                    operation.index() == 0 ? null : operation.lower(),
                                    operation.index() == 0 ? operation.lower() : operation.key())
                            .bytes();
            return GetRequest.newBuilder()
                    .setKey(key)
                    .setReadTs(operation.readTimestamp())
                    .addAllLocalWrites(localWrites(operation, valueKind))
                    .build();
        }
        var scan =
                ScanRequest.newBuilder()
                        .setReadTs(operation.readTimestamp())
                        .setLimit(operation.limit())
                        .setReverse((operation.flags() & IndexOperationTrace.DESCENDING) != 0)
                        .setStartKey(
                                IndexEntry.bound(
                                        operation.table(),
                                        operation.index(),
                                        operation.lower(),
                                        operation.lower() != null
                                                && !operation.range().lowerInclusive()))
                        .setEndKey(
                                IndexEntry.bound(
                                        operation.table(),
                                        operation.index(),
                                        operation.upper(),
                                        operation.upper() == null
                                                || operation.range().upperInclusive()));
        return scan.addAllLocalWrites(localWrites(operation, valueKind)).build();
    }
}
