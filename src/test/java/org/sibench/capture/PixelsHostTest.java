package org.sibench.capture;

import static org.junit.Assert.*;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.Test;
import org.sibench.config.ConfigValues;
import org.sibench.config.Engine;
import org.sibench.config.PixelsConfig;
import org.sibench.config.PixelsExperimentConfig;
import org.sibench.config.SibenchConfig;

public class PixelsHostTest {
    @org.junit.Rule
    public org.junit.rules.TemporaryFolder temporary = new org.junit.rules.TemporaryFolder();

    @Test
    public void fixedPortsSurviveAcrossSessionsAndAutomaticPortsRemainDistinct() throws Exception {
        int metadata, retina, etcd;
        try (var first = new ServerSocket(0);
                var second = new ServerSocket(0);
                var third = new ServerSocket(0)) {
            metadata = first.getLocalPort();
            retina = second.getLocalPort();
            etcd = third.getLocalPort();
        }
        var overrides =
                Map.of(
                        "metadata.server.port",
                        Integer.toString(metadata),
                        "retina.server.port",
                        Integer.toString(retina),
                        "etcd.port",
                        Integer.toString(etcd));
        for (int run = 0; run < 2; run++) {
            var ports = PixelsHost.ports("127.0.0.1", overrides);
            assertEquals(Integer.valueOf(metadata), ports.get("metadata"));
            assertEquals(Integer.valueOf(retina), ports.get("retina"));
            assertEquals(Integer.valueOf(etcd), ports.get("etcd"));
            assertEquals(10, ports.size());
            assertEquals(10, new java.util.HashSet<>(ports.values()).size());
        }
        assertEquals(
                10,
                new java.util.HashSet<>(PixelsHost.ports("127.0.0.1", Map.of()).values()).size());
        assertEquals(
                "metadata.server.port=18801\n",
                PixelsHost.properties(
                        "metadata.server.port=1\n",
                        Map.of("metadata.server.port", "18801"),
                        Map.of("metadata.server.port", "18801")));
    }

    @Test
    public void pixelsPropertiesReplaceUpstreamValuesAndRejectUnknownKeys() {
        String defaults = "a.x=1\n#b.x=2\nc.x=3\n";
        assertEquals(
                "a.x=5\n#b.x=2\nc.x=9\nd.x=7\n",
                PixelsHost.properties(
                        defaults,
                        Map.of("c.x", "9"),
                        new java.util.LinkedHashMap<>(Map.of("a.x", "5", "d.x", "7"))));
        assertThrows(
                IllegalArgumentException.class,
                () -> PixelsHost.properties(defaults, Map.of("z.x", "1"), Map.of()));
    }

    @Test
    public void publicEngineConfigInlinesItsOverridesForTheRunSnapshot() throws Exception {
        java.nio.file.Path root = java.nio.file.Path.of("").toAbsolutePath();
        var settings =
                SibenchConfig.engine(
                        root,
                        SibenchConfig.read(root.resolve("config/sibench.yaml")),
                        Engine.PIXELS);
        // The snapshot carries the override files' contents rather than their names.
        for (var file :
                Map.of(
                                "properties",
                                "pixels.properties",
                                "sink_properties",
                                "pixels-sink.properties")
                        .entrySet()) {
            var expected = new java.util.Properties();
            try (var input =
                    java.nio.file.Files.newInputStream(
                            root.resolve("config/engine/pixels").resolve(file.getValue()))) {
                expected.load(input);
            }
            var inlined = ConfigValues.object(settings, file.getKey());
            assertEquals(file.getKey(), expected.stringPropertyNames(), inlined.keySet());
            for (String name : expected.stringPropertyNames())
                assertEquals(name, expected.getProperty(name), inlined.get(name));
        }
        SibenchConfig.postgresSettings(
                ConfigValues.object(ConfigValues.object(settings, "source"), "settings"));
        // Every public override names an upstream Pixels key, so none is silently ignored.
        String upstream =
                java.nio.file.Files.readString(
                        root.resolve(
                                "third_party/pixels/pixels-common/src/main/resources/pixels.properties"));
        PixelsHost.properties(
                upstream,
                PixelsConfig.properties(root.resolve("config/engine/pixels/pixels.properties")),
                Map.of());
    }

    @Test
    public void nativePropertiesSurviveAndConflictsNeverSilentlyWin() throws Exception {
        var overrides =
                Map.of("retina.enable", "true", "executor.exchange.folder", "/custom/exchange");
        PixelsConfig.pixelsProperties(overrides);
        String configured =
                PixelsHost.properties(
                        "retina.enable=false\nexecutor.exchange.folder=/tmp\n",
                        overrides,
                        Map.of("retina.enable", "true"));
        var properties = new java.util.Properties();
        properties.load(new java.io.StringReader(configured));
        overrides.forEach((key, value) -> assertEquals(value, properties.getProperty(key)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsHost.properties(
                                "retina.enable=false\n",
                                Map.of("retina.enable", "false"),
                                Map.of("retina.enable", "true")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsHost.properties(
                                "node.port=1\n", Map.of("unknown.server.port", "2"), Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsHost.properties(
                                "cos.access.key=\n",
                                Map.of("sibench.cos.access.key.env", "PIXELS_CREDENTIAL"),
                                Map.of()));
        String sink =
                PixelsSink.properties(
                        Map.of("debezium.offset.flush.interval.ms", "1234"),
                        java.nio.file.Path.of("/run/sink"),
                        5432);
        assertTrue(sink.contains("debezium.offset.flush.interval.ms=1234\n"));
        assertFalse(sink.contains("debezium.offset.flush.interval.ms=60000"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        PixelsSink.properties(
                                Map.of("sink.monitor.enable", "false"),
                                java.nio.file.Path.of("/run/sink"),
                                null,
                                Map.of("sink.monitor.enable", "true")));
    }

    @Test
    public void nativeDaemonJvmOptionsAreNotReplacedByHostDefaults() {
        var options =
                java.util.List.of(
                        "-Xmx384m", "-XX:+UseSerialGC", "-Dio.netty.leakDetection.level=disabled");
        var command =
                PixelsHost.daemonCommand(
                        "java",
                        Map.of("retina", options),
                        "retina",
                        java.util.List.of(),
                        "classes");
        assertEquals(options, command.subList(1, 4));
        assertEquals(1, command.stream().filter(value -> value.startsWith("-Xmx")).count());
        assertFalse(command.contains("-Dio.netty.leakDetection.level=advanced"));
    }

    @Test
    public void deletingServiceStateRetainsSealedLocalBaseline() throws Exception {
        var root = temporary.getRoot().toPath();
        var run = java.nio.file.Files.createDirectory(root.resolve("run"));
        var storage = java.nio.file.Files.createDirectory(root.resolve("baseline"));
        var evidence = java.nio.file.Files.writeString(storage.resolve("sealed.pxl"), "sealed");
        var session = session(root);
        session.run = run;
        session.storageUri = storage.toUri().toString();
        session.stopped = true;
        session.retainData = true;
        try {
            handle(session, "{\"op\":\"delete\"}");
            assertFalse(java.nio.file.Files.exists(run));
            assertEquals("sealed", java.nio.file.Files.readString(evidence));
        } finally {
            session.socket.close();
        }
    }

    @Test
    public void fileApplicationGetsNoPostgresSourceSettings() {
        var root = java.nio.file.Path.of("/run/sink");
        String apply = PixelsSink.properties(Map.of("sink.retina.client", "8"), root, null);
        assertTrue(
                apply.contains("sink.mode=retina\n") && apply.contains("sink.retina.client=8\n"));
        assertFalse(apply.contains("debezium.") || apply.contains("sink.datasource"));
        String capture = PixelsSink.properties(Map.of(), root, 15432);
        assertTrue(
                capture.contains("sink.mode=proto\n")
                        && capture.contains("debezium.database.port=15432\n")
                        && capture.contains(
                                "debezium.offset.storage.file.filename=/run/sink/offsets.dat\n"));
    }

    @Test
    public void occupiedFixedPortsFailBeforeAnyServiceStarts() throws Exception {
        try (var occupied = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            assertThrows(
                    IOException.class,
                    () ->
                            PixelsHost.ports(
                                    "127.0.0.1",
                                    Map.of(
                                            "metadata.server.port",
                                            Integer.toString(occupied.getLocalPort()))));
            assertFalse(occupied.isClosed());
        }
    }

    /**
     * A session whose controller side has already closed; tests set the started-run state they
     * need.
     */
    private PixelsHost.Session session(java.nio.file.Path root) throws Exception {
        try (var listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                var client = new java.net.Socket("127.0.0.1", listener.getLocalPort())) {
            return new PixelsHost.Session(root, root, "test-token", listener.accept(), null);
        }
    }

    private static Object handle(PixelsHost.Session session, String request) throws Exception {
        return session.handle(JsonParser.parseString(request).getAsJsonObject());
    }

    @Test
    public void failedStartNeverOwnsOrDeletesAnExistingDirectory() throws Exception {
        var root = temporary.getRoot().toPath();
        var existing = java.nio.file.Files.createDirectory(root.resolve("existing"));
        var sentinel = java.nio.file.Files.writeString(existing.resolve("keep"), "existing state");
        // Through the controller protocol: a failed request ends its session, so delete uses a
        // fresh one.
        try (var client = PixelsHost.local(root, existing, identity())) {
            var failure =
                    assertThrows(
                            IOException.class,
                            () ->
                                    client.call(
                                            Map.of("op", "start", "run", "existing"),
                                            Duration.ofSeconds(5)));
            assertTrue(
                    failure.getMessage(),
                    failure.getMessage().contains("FileAlreadyExistsException"));
        }
        try (var client = PixelsHost.local(root, existing, identity())) {
            assertThrows(
                    IOException.class,
                    () -> client.call(Map.of("op", "delete"), Duration.ofSeconds(5)));
        }
        assertEquals("existing state", java.nio.file.Files.readString(sentinel));
    }

    @Test
    public void nativeLoadOptionsReachTheChildJvmAndInvalidOptionsFailBeforeSetup()
            throws Exception {
        var root = temporary.getRoot().toPath();
        var source = root.resolve("PixelsSetup.java");
        // Report the actual child JVM limit through the LOAD result, without requiring Pixels
        // services.
        java.nio.file.Files.writeString(
                source,
                """
                package org.sibench.pixels;
                public class PixelsSetup {
                    public static void main(String[] args) throws Exception {
                        String options = java.nio.file.Files.readString(java.nio.file.Path.of(args[4])).replace((char) 34, (char) 39);
                        if (!options.contains("'encoding_level':'1'") || !options.contains("'nulls_padding':'true'"))
                            throw new IllegalArgumentException("Native LOAD options were changed");
                        java.nio.file.Files.writeString(java.nio.file.Path.of(args[5]),
                                "t\\t" + Runtime.getRuntime().maxMemory() + "\\n");
                    }
                }
                """);
        assertEquals(
                0,
                javax.tools.ToolProvider.getSystemJavaCompiler()
                        .run(null, null, null, "-d", root.toString(), source.toString()));
        java.nio.file.Files.createDirectory(root.resolve("jars"));
        try (var jar =
                new java.util.jar.JarOutputStream(
                        java.nio.file.Files.newOutputStream(
                                root.resolve("jars/sibench-pixels.jar")))) {
            jar.putNextEntry(new java.util.jar.JarEntry("org/sibench/pixels/PixelsSetup.class"));
            java.nio.file.Files.copy(root.resolve("org/sibench/pixels/PixelsSetup.class"), jar);
            jar.closeEntry();
        }
        var session = session(root);
        session.run = root;
        session.environment = Map.of();
        session.requestDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        var request =
                JsonParser.parseString(
                                """
                {"op":"load","schema":"postgres","tables":["t"],"options":{"row_num":16,"consumer_thread_num":1,"encoding_level":1,"nulls_padding":true}}
                """)
                        .getAsJsonObject();
        try {
            assertThrows(IllegalArgumentException.class, () -> handle(session, request.toString()));
            session.jvm = Map.of("load", java.util.List.of("-Xmx256m -Xmx4g"));
            assertThrows(IllegalArgumentException.class, () -> handle(session, request.toString()));
            assertFalse(java.nio.file.Files.exists(root.resolve("load")));
            session.jvm = Map.of("load", java.util.List.of("-Xmx256m", "-XX:+UseSerialGC"));
            var response = (Map<?, ?>) handle(session, request.toString());
            long limit = ((Number) ((Map<?, ?>) response.get("rows")).get("t")).longValue();
            assertTrue(
                    "Actual LOAD heap: " + limit,
                    limit > 128L * 1024 * 1024 && limit <= 256L * 1024 * 1024);
        } finally {
            session.socket.close();
        }
    }

    @Test
    public void uploadsRejectEscapesOversizeAndSymlinksAndRemoveOnlyTheirOwnPartialFile()
            throws Exception {
        var root = temporary.getRoot().toPath();
        var run = java.nio.file.Files.createDirectory(root.resolve("run"));
        var outside = java.nio.file.Files.createDirectory(root.resolve("outside"));
        var session = session(root);
        session.run = run;
        try {
            for (String invalid : new String[] {"-1", "4294967297"})
                assertThrows(
                        IOException.class,
                        () ->
                                handle(
                                        session,
                                        "{\"op\":\"upload\",\"table\":\"t\",\"name\":\"part.tbl\",\"bytes\":"
                                                + invalid
                                                + ",\"timeout_ms\":1000}"));
            java.nio.file.Files.createSymbolicLink(run.resolve("load"), outside);
            assertThrows(
                    IOException.class,
                    () ->
                            handle(
                                    session,
                                    "{\"op\":\"upload\",\"table\":\"t\",\"name\":\"part.tbl\",\"bytes\":1,\"timeout_ms\":1000}"));
            assertFalse(java.nio.file.Files.exists(outside.resolve("t")));
            java.nio.file.Files.delete(run.resolve("load"));
            assertThrows(
                    IOException.class,
                    () ->
                            handle(
                                    session,
                                    "{\"op\":\"upload\",\"table\":\"t\",\"name\":\"part.tbl\",\"bytes\":1,\"timeout_ms\":1000}"));
            var partial = run.resolve("load/t/part.tbl");
            assertFalse(java.nio.file.Files.exists(partial));
            java.nio.file.Files.writeString(partial, "keep");
            assertThrows(
                    IOException.class,
                    () ->
                            handle(
                                    session,
                                    "{\"op\":\"upload\",\"table\":\"t\",\"name\":\"part.tbl\",\"bytes\":1,\"timeout_ms\":1000}"));
            assertEquals("keep", java.nio.file.Files.readString(partial));
        } finally {
            session.socket.close();
        }
    }

    @Test
    public void commandRecordsRedactTheTracerToken() {
        assertEquals(
                "java -Dsibench.trace.token=<redacted> -Dsibench.report.token=<redacted> -version\n",
                PixelsHost.commandRecord(
                        java.util.List.of(
                                "java",
                                "-Dsibench.trace.token=test-secret",
                                "-Dsibench.report.token=other-secret",
                                "-version")));
    }

    private static JsonObject identity() {
        return JsonParser.parseString(
                        """
                {"java":{"jars":{"tracer":"a"},"pixels_commit":"p"},
                 "native":{"pixels_commit":"p","postgresql_commit":"pg","retina_capacity":1024,"native_sources_sha256":"cpp","files":{"retina":"a"}}}
                """)
                .getAsJsonObject();
    }

    @Test
    public void configuredLongTimeoutsReachTheHostAndItsLimitRemainsEnforced() throws Exception {
        var root = temporary.getRoot().toPath();
        var runtime = SibenchConfig.read(java.nio.file.Path.of("config/sibench.yaml"));
        var settings = ConfigValues.object(runtime, "pixels_experiment");
        try (var client = PixelsHost.local(root, root.resolve("run"), identity())) {
            for (long seconds : new long[] {86401, 172800, 259200}) {
                settings.put("timeout_seconds", seconds);
                var checked =
                        PixelsExperimentConfig.settings(Map.of("pixels_experiment", settings));
                var timeout = Duration.ofSeconds(ConfigValues.integer(checked, "timeout_seconds"));
                assertTrue(
                        client.call(Map.of("op", "stop"), timeout)
                                .getAsJsonObject("exits")
                                .isEmpty());
            }
            // Send an out-of-range protocol request directly, bypassing configuration validation.
            assertThrows(
                    IOException.class,
                    () -> client.call(Map.of("op", "stop"), Duration.ofMillis(259200001)));
        }
    }

    @Test
    public void hostIdentityRejectsDifferentJavaAndNativeSemanticsButRecordsPlatformBinaries()
            throws Exception {
        var expected = identity();
        var actual = identity();
        actual.getAsJsonObject("native")
                .getAsJsonObject("files")
                .addProperty("retina", "other-platform");
        PixelsBuild.requireHost(expected, actual);
        actual.getAsJsonObject("java").getAsJsonObject("jars").addProperty("tracer", "old");
        assertThrows(IOException.class, () -> PixelsBuild.requireHost(expected, actual));
        var wrongCapacity = identity();
        wrongCapacity.getAsJsonObject("native").addProperty("retina_capacity", 512);
        assertThrows(IOException.class, () -> PixelsBuild.requireHost(expected, wrongCapacity));
        assertThrows(IOException.class, () -> PixelsBuild.requireHost(expected, null));
    }

    @Test
    public void silentHandshakeAndSilentRequestTimeOutAndCloseTheConnection() throws Exception {
        for (boolean handshake : new boolean[] {true, false}) {
            try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                var worker = Executors.newSingleThreadExecutor();
                try {
                    var peer =
                            worker.submit(
                                    () -> {
                                        try (var socket = server.accept()) {
                                            socket.setSoTimeout(handshake ? 35_000 : 5000);
                                            var input =
                                                    new DataInputStream(socket.getInputStream());
                                            input.readNBytes(input.readInt());
                                            if (!handshake) {
                                                byte[] reply =
                                                        ("{\"build\":" + identity() + "}")
                                                                .getBytes(StandardCharsets.UTF_8);
                                                var output =
                                                        new DataOutputStream(
                                                                socket.getOutputStream());
                                                output.writeInt(reply.length);
                                                output.write(reply);
                                                output.flush();
                                                input.readNBytes(input.readInt());
                                            }
                                            assertEquals(-1, input.read());
                                        }
                                        return null;
                                    });
                    long start = System.nanoTime();
                    IOException failure =
                            assertThrows(
                                    IOException.class,
                                    () -> {
                                        try (var client =
                                                PixelsHost.Client.connect(
                                                        "127.0.0.1:" + server.getLocalPort(),
                                                        "token",
                                                        identity())) {
                                            assertEquals(identity(), client.identity());
                                            client.call(
                                                    Map.of("op", "stop"), Duration.ofMillis(200));
                                        }
                                    });
                    assertTrue(failure.getMessage(), failure.getMessage().contains("timed out"));
                    // The handshake has the production 30-second bound; the request its own 200 ms.
                    long elapsed = System.nanoTime() - start;
                    assertTrue(elapsed < TimeUnit.SECONDS.toNanos(handshake ? 34 : 4));
                    if (handshake) assertTrue(elapsed >= TimeUnit.SECONDS.toNanos(29));
                    peer.get(handshake ? 35 : 5, TimeUnit.SECONDS);
                } finally {
                    worker.shutdownNow();
                }
            }
        }
    }

    @Test
    public void uploadDeadlineAlsoInterruptsABlockedSocketWrite() throws Exception {
        var file = java.nio.file.Files.createTempFile("pixels-upload-", ".tbl");
        try (var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            try (var data =
                    java.nio.channels.FileChannel.open(
                            file, java.nio.file.StandardOpenOption.WRITE)) {
                data.position(32L * 1024 * 1024 - 1);
                data.write(java.nio.ByteBuffer.wrap(new byte[] {0}));
            }
            var worker = Executors.newSingleThreadExecutor();
            try {
                var peer =
                        worker.submit(
                                () -> {
                                    try (var socket = server.accept()) {
                                        socket.setSoTimeout(5000);
                                        var input = new DataInputStream(socket.getInputStream());
                                        input.readNBytes(input.readInt());
                                        var output = new DataOutputStream(socket.getOutputStream());
                                        byte[] reply =
                                                ("{\"build\":" + identity() + "}")
                                                        .getBytes(StandardCharsets.UTF_8);
                                        output.writeInt(reply.length);
                                        output.write(reply);
                                        output.flush();
                                        input.readNBytes(input.readInt());
                                        Thread.sleep(600);
                                        assertTrue(
                                                input.transferTo(
                                                                java.io.OutputStream
                                                                        .nullOutputStream())
                                                        < java.nio.file.Files.size(file));
                                    }
                                    return null;
                                });
                try (var client =
                        PixelsHost.Client.connect(
                                "127.0.0.1:" + server.getLocalPort(), "token", identity())) {
                    var failure =
                            assertThrows(
                                    IOException.class,
                                    () ->
                                            client.upload(
                                                    "t", "t.tbl", file, Duration.ofMillis(200)));
                    assertTrue(failure.getMessage(), failure.getMessage().contains("timed out"));
                }
                peer.get(5, TimeUnit.SECONDS);
            } finally {
                worker.shutdownNow();
            }
        } finally {
            java.nio.file.Files.delete(file);
        }
    }
}
