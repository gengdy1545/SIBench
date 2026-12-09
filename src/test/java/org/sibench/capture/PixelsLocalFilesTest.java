package org.sibench.capture;

import static org.junit.Assert.*;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.Test;

/** Exercises the JDK-only local storage binding without requiring running Pixels services. */
public class PixelsLocalFilesTest {
    @org.junit.Rule
    public org.junit.rules.TemporaryFolder temporary = new org.junit.rules.TemporaryFolder();

    @Test
    public void restoreCopiesDoNotAliasOrReplaceEvidenceAndCleanupDoesNotFollowLinks()
            throws Exception {
        Path root = temporary.getRoot().toPath();
        Path classes = Files.createDirectory(root.resolve("classes"));
        assertEquals(
                0,
                javax.tools.ToolProvider.getSystemJavaCompiler()
                        .run(
                                null,
                                null,
                                null,
                                "--release",
                                "17",
                                "-d",
                                classes.toString(),
                                "src/main/native/pixels/LocalBaselineFiles.java"));
        try (var loader =
                new java.net.URLClassLoader(new java.net.URL[] {classes.toUri().toURL()})) {
            var binding = loader.loadClass("org.sibench.pixels.LocalBaselineFiles");
            var copy = binding.getMethod("copy", Path.class, Path.class);
            var delete = binding.getMethod("delete", Path.class);
            Path sealed = Files.writeString(root.resolve("sealed.pxl"), "baseline");
            Path run = Files.createDirectory(root.resolve("run")),
                    target = run.resolve("restored.pxl");
            copy.invoke(null, sealed, target);
            assertEquals("baseline", Files.readString(target));
            Files.writeString(target, "experiment");
            assertEquals("baseline", Files.readString(sealed));
            var duplicate =
                    assertThrows(
                            java.lang.reflect.InvocationTargetException.class,
                            () -> copy.invoke(null, sealed, target));
            assertTrue(duplicate.getCause() instanceof java.nio.file.FileAlreadyExistsException);
            Path link = Files.createSymbolicLink(root.resolve("link.pxl"), sealed);
            assertThrows(
                    java.lang.reflect.InvocationTargetException.class,
                    () -> copy.invoke(null, link, run.resolve("bad.pxl")));
            Files.createSymbolicLink(run.resolve("external"), root);
            delete.invoke(null, run);
            assertFalse(Files.exists(run));
            assertEquals("baseline", Files.readString(sealed));
        }
    }
}
