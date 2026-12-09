package org.sibench.config;

import static org.junit.Assert.*;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.Test;

public class ObjectStoreTest {
    private static Map<String, Object> connection(String endpoint) {
        return Map.of(
                "endpoint",
                endpoint,
                "region",
                "test",
                "addressing",
                "path",
                "access_key_env",
                "SIBENCH_TEST_MISSING_KEY",
                "secret_key_env",
                "SIBENCH_TEST_MISSING_SECRET");
    }

    /** A connection whose credential variables exist in every environment. */
    private static Map<String, Object> resolvable(String endpoint) {
        var connection = new LinkedHashMap<>(connection(endpoint));
        connection.put("access_key_env", "PATH");
        connection.put("secret_key_env", "PATH");
        return connection;
    }

    private static Map<String, Object> runtime(Map<String, Object> stores) {
        return SibenchConfig.of(
                Map.of("schema_version", 1, "purpose", "sibench", "object_storage", stores));
    }

    @Test
    public void uriRoutesBothProvidersWithoutReadingUnusedCredentials() throws Exception {
        var runtime =
                runtime(
                        Map.of(
                                "aws",
                                resolvable("http://127.0.0.1:1"),
                                "cos",
                                connection("http://127.0.0.1:2")));
        var aws = ObjectStore.of(runtime, "s3://aws-bucket/traces/ycsb-a/");
        assertEquals("aws", aws.profile());
        assertEquals("http://127.0.0.1:1", aws.endpoint());
        assertEquals("aws-bucket", aws.bucket());
        assertEquals("traces/ycsb-a", aws.objectPath());
        // The COS connection's variables are unset; only selecting it reads them.
        assertThrows(
                java.io.IOException.class,
                () -> ObjectStore.of(runtime, "cos://cos-bucket/work/index/run"));
    }

    @Test
    public void rejectsAmbiguousPathsAndDoesNotFallBackToAnotherProvider() {
        for (String path :
                new String[] {
                    "relative/path",
                    "/absolute/path",
                    "https://bucket/a",
                    "s3://bucket/",
                    "s3://bucket",
                    "s3://bucket/a/../b",
                    "cos://bucket/a/./b",
                    "s3://bucket/a//b",
                    "s3://bucket/a%2fb",
                    "cos://bucket/a?token=x",
                    "s3://user@bucket/a",
                    "s3://bucket:80/a",
                    "cos://bucket/a#x",
                    "s3://bucket/a\\b"
                }) assertThrows(path, IllegalArgumentException.class, () -> ObjectStore.uri(path));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ObjectStore.of(
                                runtime(Map.of("cos", resolvable("https://cos.example"))),
                                "s3://bucket/a"));
        var connection = new LinkedHashMap<>(connection("https://example.com"));
        connection.put("bucket", "duplicate-owner");
        assertThrows(
                IllegalArgumentException.class,
                () -> ObjectStore.validate(Map.of("aws", connection)));
    }

    @Test
    public void nativeConnectionsResolveOnlySelectedVariablesAndRedactValues() throws Exception {
        var runtime =
                runtime(
                        Map.of(
                                "aws",
                                resolvable("https://example.com"),
                                "cos",
                                connection("https://cos.example")));
        var store = ObjectStore.of(runtime, "s3://bucket/index/run/");
        assertEquals("aws", store.profile());
        assertEquals("s3://bucket/index/run", store.location());
        assertEquals(System.getenv("PATH"), store.accessKey());
        assertFalse(store.toString().contains(System.getenv("PATH")));
    }
}
