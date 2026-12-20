package org.sibench.adapters;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.concurrent.CompletionStage;
import org.relive.Protocol;
import org.relive.ReliveClient;

/**
 * Resolve the optional async API before initializing storage. The default distribution pins a
 * Relive version without this class. An explicit opt-in must never fall back to synchronous writes.
 */
final class ReliveAsync implements AutoCloseable {
    record Factory(MethodHandle constructor, MethodHandle submit) {
        ReliveAsync open(List<ReliveClient> clients, String shard, int rows) throws IOException {
            try {
                var queue = (AutoCloseable) constructor.invoke(clients, shard, rows);
                return new ReliveAsync(queue, submit.bindTo(queue));
            } catch (Throwable error) {
                throw failure(error);
            }
        }
    }

    static Factory resolve() throws IOException {
        try {
            var type = Class.forName("org.relive.AsyncWriter").asSubclass(AutoCloseable.class);
            var lookup = MethodHandles.publicLookup();
            var constructor =
                    lookup.findConstructor(
                            type,
                            MethodType.methodType(void.class, List.class, String.class, int.class));
            var submit =
                    lookup.findVirtual(
                            type,
                            "submit",
                            MethodType.methodType(CompletionStage.class, Protocol.Write.class));
            return new Factory(constructor, submit);
        } catch (ReflectiveOperationException | ClassCastException | LinkageError error) {
            throw new IOException(
                    "async_batch_rows requires a compatible org.relive.AsyncWriter", error);
        }
    }

    private final AutoCloseable queue;
    private final MethodHandle submit;

    private ReliveAsync(AutoCloseable queue, MethodHandle submit) {
        this.queue = queue;
        this.submit = submit;
    }

    private static IOException failure(Throwable error) {
        if (error instanceof Error fatal) throw fatal;
        if (error instanceof RuntimeException runtime) throw runtime;
        return error instanceof IOException io
                ? io
                : new IOException("Relive async writer failed", error);
    }

    @SuppressWarnings("unchecked")
    CompletionStage<Protocol.Ack> submit(Protocol.Write request) throws IOException {
        try {
            return (CompletionStage<Protocol.Ack>) submit.invokeExact(request);
        } catch (Throwable error) {
            throw failure(error);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            queue.close();
        } catch (Exception error) {
            throw failure(error);
        }
    }
}
