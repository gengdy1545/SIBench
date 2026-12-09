package org.sibench.capture;

import com.google.gson.GsonBuilder;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Files a stage writes into its fresh output directory: each is created once and never replaced.
 */
final class OutputFiles {
    private OutputFiles() {}

    static void json(Path file, Object value) throws IOException {
        Files.writeString(
                file,
                new GsonBuilder().setPrettyPrinting().create().toJson(value),
                StandardOpenOption.CREATE_NEW);
    }

    /**
     * Keeps the stack trace as {@code failure.txt}; a write error is attached to the failure, never
     * replaces it.
     */
    static void failure(Path output, Throwable failure) {
        var stack = new StringWriter();
        failure.printStackTrace(new PrintWriter(stack));
        try {
            Files.writeString(
                    output.resolve("failure.txt"), stack.toString(), StandardOpenOption.CREATE_NEW);
        } catch (Exception diagnostic) {
            failure.addSuppressed(diagnostic);
        }
    }
}
