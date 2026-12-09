package org.sibench.adapters;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** Real service acceptance process: stdin requests a clean close of both server and backend. */
public final class IndexServerAcceptance {
    public static void main(String[] args) throws Exception {
        if (args.length != 2) throw new IllegalArgumentException("Expected CONFIG SERVICE_CONFIG");
        var config =
                ServiceConfig.ofServer(
                        Path.of("").toAbsolutePath(),
                        Path.of(args[1]),
                        org.sibench.config.SibenchConfig.read(Path.of(args[0])));
        var backend = config.backend();
        IndexServer server = null;
        Throwable failure = null;
        try {
            server = IndexServer.start(config.port(), backend, config.execution());
            System.out.println("READY " + server.port());
            System.out.flush();
            var input =
                    new java.io.BufferedReader(
                            new java.io.InputStreamReader(System.in, StandardCharsets.UTF_8));
            if (!"close".equals(input.readLine()))
                throw new IllegalStateException("Missing clean-close request");
        } catch (Exception | Error error) {
            failure = error;
            throw error;
        } finally {
            try {
                if (server == null) backend.close();
                else server.closeWithBackend();
            } catch (Exception | Error error) {
                if (failure == null) throw error;
                failure.addSuppressed(error);
            }
        }
        System.out.println("CLOSED");
    }
}
