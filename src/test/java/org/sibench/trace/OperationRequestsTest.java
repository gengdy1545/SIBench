package org.sibench.trace;

import static org.junit.Assert.*;

import org.junit.Test;
import org.sibench.adapters.ValueKind;
import org.sibench.adapters.proto.*;
import org.sibench.trace.IndexOperationTrace.Operation;
import org.sibench.trace.IndexOperationTrace.Range;

public class OperationRequestsTest {
    private static Operation query(long sourceEvent, long key, long count) {
        return IndexOperationTrace.search(
                        sourceEvent, 1, 0, Range.equal(IndexKey.ofInt(key)), 10, count, 0)
                .withWorkUnitId(7);
    }

    @Test
    public void exactKeysUseGetAndNonuniqueSecondaryValuesUseScan() throws Exception {
        var primary = OperationRequests.request(query(1, 7, 1), ValueKind.ROW_ID);
        assertTrue(primary instanceof GetRequest);
        assertEquals(10, ((GetRequest) primary).getReadTs());
        var point = Range.equal(IndexKey.ofInt(7));
        var secondary =
                OperationRequests.request(
                        IndexOperationTrace.search(2, 1, 1, point, 10, 2, 0), ValueKind.ROW_ID);
        assertTrue(secondary instanceof ScanRequest);
        assertEquals(10, ((ScanRequest) secondary).getReadTs());
        assertEquals(0, ((ScanRequest) secondary).getLimit());
        var pinned =
                OperationRequests.request(
                        IndexOperationTrace.search(
                                3, 1, 1, point, IndexKey.ofInt(9), 10, 1, 0, 0, 0),
                        ValueKind.ROW_ID);
        assertTrue(pinned instanceof GetRequest);
        assertEquals(
                new IndexEntry(1, 1, IndexKey.ofInt(7), IndexKey.ofInt(9)).bytes(),
                ((GetRequest) pinned).getKey());
    }
}
