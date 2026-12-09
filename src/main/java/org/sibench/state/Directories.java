package org.sibench.state;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

/** Disposable local working trees: closed engine data, spill and scratch directories. */
public final class Directories {
    private Directories() {}

    /** Deletes the tree bottom-up and fails on the first entry it cannot remove. */
    public static void deleteTree(Path root) throws IOException {
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
        }
    }
}
