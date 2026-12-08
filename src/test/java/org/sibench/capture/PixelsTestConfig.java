package org.sibench.capture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.sibench.config.PixelsConfig;

/** Explicit small process budgets for native checks, independent of the public full-scale profile. */
final class PixelsTestConfig {
    private PixelsTestConfig() {}

    static Map<String, Object> jvm() {
        var result = new LinkedHashMap<String, Object>();
        for (String role : PixelsConfig.JVM_ROLES)
            result.put(role, List.of(role.equals("retina") ? "-Xmx4g" : "-Xmx1g",
                    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED"));
        return result;
    }

    static Map<String, Object> jvmFiles(Path directory) throws Exception {
        var result = new LinkedHashMap<String, Object>();
        for (var entry : jvm().entrySet()) {
            Path file = directory.resolve(entry.getKey() + "-jvm.config");
            Files.writeString(file, String.join("\n", PixelsConfig.jvmOptions(entry.getValue())) + "\n");
            result.put(entry.getKey(), file.toString());
        }
        return result;
    }

    static Map<String, Object> load(long rows) {
        return Map.of("row_num", rows, "consumer_thread_num", 1, "encoding_level", 2, "nulls_padding", false);
    }
}
