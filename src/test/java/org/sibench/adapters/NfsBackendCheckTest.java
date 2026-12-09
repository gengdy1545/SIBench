package org.sibench.adapters;

import static org.junit.Assert.*;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.adapters.proto.GetRequest;
import org.sibench.adapters.proto.Mutation;
import org.sibench.adapters.proto.PutRequest;
import org.sibench.adapters.proto.ScanRequest;
import org.sibench.trace.IndexEntry;

public class NfsBackendCheckTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private VersionedIndexBackend seed(Path path) throws Exception {
        var backend = VersionedIndexBackend.create(path, ValueKind.ROW_ID);
        var writes = new ArrayList<Mutation>();
        for (int i = 0; i < 1024; i++)
            writes.add(
                    Mutation.newBuilder()
                            .setPut(
                                    PutRequest.newBuilder()
                                            .setKey(
                                                    ByteString.copyFromUtf8(
                                                            String.format(
                                                                    java.util.Locale.ROOT,
                                                                    "key-%04d",
                                                                    i)))
                                            .setTs(10)
                                            .setValue(IndexEntry.rowId(10000 + i)))
                            .build());
        backend.writeBatchAsync(writes).get();
        return backend;
    }

    @Test
    public void correctValuesPassAndWrongValueWithSameCountFails() throws Exception {
        try (var backend = seed(temporary.getRoot().toPath().resolve("index"))) {
            assertEquals(6144L, NfsBackendCheck.check(backend, false).get("gets"));
            backend.writeAsync(
                            Mutation.newBuilder()
                                    .setPut(
                                            PutRequest.newBuilder()
                                                    .setKey(ByteString.copyFromUtf8("key-0017"))
                                                    .setTs(10)
                                                    .setValue(IndexEntry.rowId(999999)))
                                    .build())
                    .get();
            assertTrue(
                    assertThrows(IOException.class, () -> NfsBackendCheck.check(backend, false))
                            .getMessage()
                            .contains("Get value mismatch"));
        }
    }

    @Test
    public void wrongScanValueWithSameCountFailsEvenWhenGetsAreCorrect() throws Exception {
        try (var backend = seed(temporary.getRoot().toPath().resolve("index"))) {
            IndexBackend faulty =
                    new IndexBackend() {
                        @Override
                        public IndexDescription describe() {
                            return backend.describe();
                        }

                        @Override
                        public ByteString get(GetRequest get) throws IOException {
                            return backend.get(get);
                        }

                        @Override
                        public void scan(ScanRequest scan, ValueSink sink) throws IOException {
                            boolean[] first = {true};
                            backend.scan(
                                    scan,
                                    value -> {
                                        sink.accept(first[0] ? IndexEntry.rowId(999999) : value);
                                        first[0] = false;
                                    });
                        }

                        @Override
                        public CompletableFuture<Void> writeBatchAsync(List<Mutation> writes) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public void bind(String binding) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public void flush() {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public void close() {}
                    };
            assertTrue(
                    assertThrows(IOException.class, () -> NfsBackendCheck.check(faulty, false))
                            .getMessage()
                            .contains("Scan mismatch"));
        }
    }
}
