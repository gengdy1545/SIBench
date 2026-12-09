package org.sibench.config;

import static org.sibench.config.ConfigValues.*;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

/**
 * Shared object-storage connections. URI schemes select AWS or COS; credentials are resolved only
 * when opening a connection and never included in recorded settings. Components that open their own
 * clients receive the {@link Connection} with its credential variable names instead.
 */
public record ObjectStore(
        String profile,
        String endpoint,
        String region,
        String bucket,
        String objectPath,
        boolean virtualHosted,
        String accessKey,
        String secretKey,
        String sessionToken) {
    public static ObjectStore of(Path runtime, String location) throws IOException {
        return of(SibenchConfig.read(runtime), location);
    }

    /**
     * The connection {@code location}'s scheme selects in a validated runtime document; credentials
     * are read from the named environment variables only now, for this connection.
     */
    public static ObjectStore of(Map<String, Object> runtime, String location) throws IOException {
        URI uri = uri(location);
        var connection = Connection.of(runtime, uri.getScheme());
        String path = uri.getPath().substring(1);
        return new ObjectStore(
                connection.profile(),
                connection.endpoint(),
                connection.region(),
                uri.getHost(),
                path.endsWith("/") ? path.substring(0, path.length() - 1) : path,
                connection.virtualHosted(),
                secret(connection.accessKeyEnv(), true),
                secret(connection.secretKeyEnv(), true),
                connection.sessionTokenEnv() == null
                        ? ""
                        : secret(connection.sessionTokenEnv(), false));
    }

    /**
     * One runtime connection without its credential values: {@code sessionTokenEnv} is null when
     * the connection names no session token.
     */
    public record Connection(
            String profile,
            String endpoint,
            String region,
            boolean virtualHosted,
            String accessKeyEnv,
            String secretKeyEnv,
            String sessionTokenEnv) {
        /**
         * The connection a URI scheme ({@code s3} or {@code cos}) selects in a validated runtime
         * document.
         */
        public static Connection of(Map<String, Object> runtime, String scheme) {
            require(
                    Set.of("s3", "cos").contains(scheme),
                    "Object storage scheme must be s3 or cos");
            String profile = scheme.equals("s3") ? "aws" : "cos";
            require(
                    runtime.containsKey("object_storage")
                            && object(runtime, "object_storage").containsKey(profile),
                    "Configure object_storage." + profile + " for " + scheme + "://");
            var store = object(object(runtime, "object_storage"), profile);
            return new Connection(
                    profile,
                    string(store, "endpoint"),
                    string(store, "region"),
                    string(store, "addressing").equals("virtual_hosted"),
                    string(store, "access_key_env"),
                    string(store, "secret_key_env"),
                    store.containsKey("session_token_env")
                            ? string(store, "session_token_env")
                            : null);
        }
    }

    public static URI uri(String location) {
        URI uri = URI.create(location);
        require(
                uri.getScheme() != null && Set.of("s3", "cos").contains(uri.getScheme()),
                "Object path must use s3:// or cos://");
        require(
                uri.getHost() != null
                        && uri.getHost().matches("[a-z0-9][a-z0-9.-]*[a-z0-9]")
                        && uri.getRawUserInfo() == null
                        && uri.getPort() == -1
                        && uri.getRawQuery() == null
                        && uri.getRawFragment() == null,
                "Invalid object-storage bucket URI");
        String path = uri.getRawPath();
        require(
                path != null && path.matches("/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*/?"),
                "Object URI needs a nonempty canonical path");
        for (String part : path.substring(1).split("/"))
            require(!part.equals(".") && !part.equals(".."), "Object path traversal");
        return uri;
    }

    public static void validate(Map<String, Object> stores) {
        for (String name : stores.keySet()) {
            require(
                    Set.of("aws", "cos").contains(name),
                    "Unknown object-storage connection: " + name);
            var store = object(stores, name);
            allowKeys(
                    store,
                    Set.of(
                            "endpoint",
                            "region",
                            "addressing",
                            "access_key_env",
                            "secret_key_env",
                            "session_token_env"),
                    "object storage");
            URI endpoint = URI.create(string(store, "endpoint"));
            require(
                    endpoint.getScheme() != null
                            && Set.of("https", "http").contains(endpoint.getScheme())
                            && endpoint.getHost() != null
                            && endpoint.getRawUserInfo() == null
                            && endpoint.getRawQuery() == null
                            && endpoint.getRawFragment() == null
                            && (endpoint.getPath().isEmpty() || endpoint.getPath().equals("/")),
                    "Invalid object-storage endpoint");
            require(!string(store, "region").isBlank(), "Storage region must not be blank");
            require(
                    Set.of("virtual_hosted", "path").contains(string(store, "addressing")),
                    "Invalid storage addressing");
            for (String key : Set.of("access_key_env", "secret_key_env", "session_token_env"))
                if (!key.equals("session_token_env") || store.containsKey(key))
                    require(
                            string(store, key).matches("[A-Za-z_][A-Za-z0-9_]*"),
                            "Invalid credential variable: " + key);
        }
    }

    public String location() {
        return (profile.equals("aws") ? "s3" : "cos") + "://" + bucket + "/" + objectPath;
    }

    private static String secret(String variable, boolean required) throws IOException {
        String value = System.getenv(variable);
        if (value == null || value.isEmpty()) {
            if (required) throw new IOException("Environment variable " + variable + " is not set");
            return "";
        }
        return value;
    }

    /** Everything but the credentials. */
    @Override
    public String toString() {
        return "ObjectStore[profile="
                + profile
                + ", endpoint="
                + endpoint
                + ", region="
                + region
                + ", bucket="
                + bucket
                + ", objectPath="
                + objectPath
                + ", virtualHosted="
                + virtualHosted
                + "]";
    }
}
