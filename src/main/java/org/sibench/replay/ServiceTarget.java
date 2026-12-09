package org.sibench.replay;

import static org.sibench.config.ConfigValues.*;

import java.util.Map;
import java.util.Set;
import org.sibench.adapters.ServiceConfig;
import org.sibench.adapters.ValueKind;

/**
 * Where a replay sends its operations ({@code target.service} of a replay config): any index
 * service speaking the gRPC protocol at {@code endpoint: host:port}, holding {@code value} ({@code
 * locator} or {@code row_id}) entries.
 */
public record ServiceTarget(String endpoint, ValueKind value) {
    public ServiceTarget {
        require(endpoint != null && !endpoint.isBlank(), "A replay target needs an endpoint");
        require(value != null, "A replay target needs a value kind");
    }

    public static ServiceTarget of(Map<String, Object> document) {
        var service = object(object(document, "target"), "service");
        allowKeys(service, Set.of("endpoint", "value"), "target.service");
        return new ServiceTarget(string(service, "endpoint"), ServiceConfig.value(service));
    }
}
