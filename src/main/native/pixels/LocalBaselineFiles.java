package org.sibench.pixels;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;

/**
 * Local baseline copies are independent files; mutable experiment state never aliases sealed input.
 */
public final class LocalBaselineFiles {
    private LocalBaselineFiles() {}

    public static void copy(Path source, Path destination) throws IOException {
        if (!source.toRealPath().equals(source)
                || !Files.isRegularFile(source)
                || !destination.getParent().toRealPath().equals(destination.getParent()))
            throw new IOException("Symbolic or nonregular local baseline path");
        Files.copy(source, destination); // CREATE_NEW semantics; never replace existing evidence.
    }

    public static void delete(Path root) throws IOException {
        if (!root.toRealPath().equals(root)) throw new IOException("Symbolic local storage root");
        Files.walkFileTree(
                root,
                new SimpleFileVisitor<>() {
                    @Override
                    public FileVisitResult visitFile(Path file, BasicFileAttributes attributes)
                            throws IOException {
                        Files.delete(file);
                        return FileVisitResult.CONTINUE;
                    }

                    @Override
                    public FileVisitResult postVisitDirectory(Path directory, IOException failure)
                            throws IOException {
                        if (failure != null) throw failure;
                        Files.delete(directory);
                        return FileVisitResult.CONTINUE;
                    }
                });
    }
}
