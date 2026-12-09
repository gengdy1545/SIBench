package org.sibench.adapters;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.Test;
import org.sibench.config.ObjectStore;

/** Explicit AWS S3 integration check; requires a fresh object prefix and built JNI. */
public class SlateDbStoreCheck {
    private static String required(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank())
            throw new IllegalArgumentException("Required property: " + name);
        return value;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    public void sameInstanceAckRangesSnapshotFlushAndReopen() throws Exception {
        ObjectStore objects =
                ObjectStore.of(
                        Path.of(required("sibench.slatedb.storage")),
                        required("sibench.slatedb.uri"));
        var config =
                org.sibench.config.ConfigValues.parse(
                        Files.readString(Path.of("config/index/slatedb.yaml")));
        var options =
                (CloudEngineOptions.SlateDb)
                        CloudEngineOptions.parse(
                                "slatedb",
                                org.sibench.config.ConfigValues.object(config, "engine"));
        try (var store = SlateDbStore.create(objects, true, options)) {
            store.put(bytes("a"), bytes("A"));
            store.put(bytes("b"), bytes("B"));
            store.put(bytes("d"), bytes("D"));
            assertArrayEquals(bytes("A"), store.get(bytes("a")));
            assertNull(store.get(bytes("absent")));
            try (var cursor = store.cursor(bytes("b"), bytes("e"))) {
                store.put(bytes("b"), bytes("replacement"));
                cursor.seek(bytes("a"));
                assertTrue(cursor.valid());
                assertArrayEquals(bytes("b"), cursor.key());
                assertArrayEquals(bytes("B"), cursor.value());
                cursor.next();
                assertTrue(cursor.valid());
                assertArrayEquals(bytes("d"), cursor.key());
                cursor.next();
                assertFalse(cursor.valid());
                cursor.seekForPrev(bytes("z"));
                assertTrue(cursor.valid());
                assertArrayEquals(bytes("d"), cursor.key());
                cursor.prev();
                assertTrue(cursor.valid());
                assertArrayEquals(bytes("b"), cursor.key());
                cursor.prev();
                assertFalse(cursor.valid());
                cursor.seekForPrev(bytes("c"));
                assertTrue(cursor.valid());
                assertArrayEquals(bytes("b"), cursor.key());
                cursor.seek(bytes("e"));
                assertFalse(cursor.valid());
            }
            assertArrayEquals(bytes("replacement"), store.get(bytes("b")));
            store.flush();
            long[] writes = store.objectRequests().get("write");
            assertTrue(
                    "Remote uploads and their bytes are counted", writes[0] > 0 && writes[2] > 0);
        }
        assertThrows(IOException.class, () -> SlateDbStore.create(objects, true, options));
        try (var reopened = SlateDbStore.open(objects, true, options)) {
            assertArrayEquals(bytes("replacement"), reopened.get(bytes("b")));
        }
    }
}
