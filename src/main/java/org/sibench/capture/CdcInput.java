package org.sibench.capture;

import static org.sibench.capture.InputFiles.*;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.pixelsdb.pixels.sink.SinkProto;
import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.util.HashMap;
import java.util.Map;
import org.sibench.capture.CsvInput.Table;
import org.sibench.config.Digests;

/** Portable, closed row-CDC inputs. This is independent of the Index Trace format. */
public final class CdcInput {
    static final int MAX_FRAME = 16 << 20;

    private CdcInput() {}

    record Counts(long transactions, long changes, long businessChanges, long markers) {
        Counts plus(Counts other) {
            return new Counts(
                    Math.addExact(transactions, other.transactions),
                    Math.addExact(changes, other.changes),
                    Math.addExact(businessChanges, other.businessChanges),
                    Math.addExact(markers, other.markers));
        }
    }

    private record Observed(Counts counts, long businessTransactions) {}

    record Verified(Path directory, JsonObject manifest, Counts counts, String manifestSha256) {}

    interface Frame {
        void accept(int table, byte[] bytes) throws Exception;
    }

    interface Admission {
        boolean admit() throws Exception;
    }

    /**
     * Validates frames and file identities during the one pass that forwards a complete transaction
     * prefix. Admission is checked only before BEGIN; a stop still validates the rest of the
     * consumed file.
     */
    static Counts stream(
            Path directory, JsonObject document, long maximum, Admission admission, Frame target)
            throws Exception {
        require(maximum >= 0, "Negative CDC transaction limit");
        var tables = descriptors(directory, document, false);
        var selection = new Selection(maximum, admission, target);
        var actual = new Counts(0, 0, 0, 0);
        long businessTransactions = 0;
        int consumed = 0;
        var inventory = document.getAsJsonArray("cdc_files");
        for (var item : inventory) {
            if (selection.done()) break;
            var file = item.getAsJsonObject();
            var observed =
                    scan(
                            resolve(directory, file.get("path").getAsString()),
                            file,
                            tables,
                            selection);
            actual = actual.plus(observed.counts());
            businessTransactions =
                    Math.addExact(businessTransactions, observed.businessTransactions());
            consumed++;
        }
        if (consumed == inventory.size())
            verifyCounts(document, new Observed(actual, businessTransactions));
        require(
                selection.stopped || maximum == 0 || selection.transactions == maximum,
                "Requested transaction prefix exceeds CDC input");
        return selection.counts();
    }

    private static final class Selection {
        private final long maximum;
        private final Admission admission;
        private final Frame target;
        private long transactions, changes, business, markers;
        private boolean stopped, forwarding;

        Selection(long maximum, Admission admission, Frame target) {
            this.maximum = maximum;
            this.admission = admission;
            this.target = target;
        }

        boolean done() {
            return stopped || maximum > 0 && transactions == maximum;
        }

        Counts counts() {
            return new Counts(transactions, changes, business, markers);
        }

        void frame(int key, byte[] bytes, boolean begin, boolean end, boolean marker)
                throws Exception {
            if (begin) {
                forwarding = !done();
                if (forwarding && !admission.admit()) {
                    stopped = true;
                    forwarding = false;
                }
            }
            if (!forwarding) return;
            target.accept(key, bytes);
            if (end) {
                transactions++;
                forwarding = false;
            } else if (key != -1) {
                changes++;
                if (marker) markers++;
                else business++;
            }
        }
    }

    /**
     * Binds retained CSVs by their sealed descriptors. A nested baseline is referenced without
     * copying its payloads. Validation hashes and counts every CSV before publication, including
     * nested and materialized inputs.
     */
    static Map<String, Object> publish(
            Path output, CsvInput.Verified csv, Counts expected, Map<String, Object> evidence)
            throws Exception {
        var document = new JsonObject();
        for (String field :
                java.util.List.of("baseline_rows", "schema", "source_ddl", "baseline_files"))
            document.add(field, csv.manifest().get(field).deepCopy());
        if (csv.directory().startsWith(output) && !csv.directory().equals(output)) {
            Path prefix = output.relativize(csv.directory());
            for (var entry : document.getAsJsonObject("baseline_files").entrySet()) {
                var file = entry.getValue().getAsJsonObject();
                file.addProperty("path", prefix.resolve(file.get("path").getAsString()).toString());
            }
        }
        document.addProperty("kind", "pixels_cdc_input");
        document.addProperty("status", "complete");
        var inventory =
                JsonParser.parseString(Files.readString(output.resolve("cdc/files.json")))
                        .getAsJsonArray();
        var files = new JsonArray();
        for (var item : inventory) {
            var value = item.getAsJsonObject().deepCopy();
            value.addProperty("path", "cdc/" + value.remove("name").getAsString());
            files.add(value);
        }
        document.add("cdc_files", files);
        document.add("counts", new Gson().toJsonTree(expected));
        var source = new Gson().toJsonTree(evidence).getAsJsonObject();
        source.addProperty("csv_manifest_sha256", csv.sha256());
        document.add("source_evidence", source);
        validate(output, document);
        // Publication is last; a failed verification leaves diagnostics and the closed source
        // database.
        OutputFiles.json(output.resolve("manifest.json"), document);
        return new Gson().fromJson(document, Map.class);
    }

    /**
     * Mounted remote stores may expose the writer's closed file length to another process later.
     * This barrier only waits for the recorded lengths; publish still verifies every byte and
     * transaction.
     */
    static void awaitClosedFileSizes(Path output, java.time.Duration timeout) throws Exception {
        var inventory =
                JsonParser.parseString(Files.readString(output.resolve("cdc/files.json")))
                        .getAsJsonArray();
        require(!inventory.isEmpty(), "Missing closed CDC files");
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            boolean visible = true;
            int number = 0;
            for (var item : inventory) {
                var file = item.getAsJsonObject();
                String name = file.get("name").getAsString();
                require(
                        name.equals(String.format("%08d.proto", number++)),
                        "Invalid closed CDC file name");
                Path path = output.resolve("cdc").resolve(name);
                if (!Files.exists(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) visible = false;
                else if (Files.size(resolve(output, "cdc/" + name)) != number(file, "bytes"))
                    visible = false;
            }
            if (visible) return;
            if (System.nanoTime() >= deadline)
                throw new IOException(
                        "Closed CDC file sizes did not become visible before the deadline");
            Thread.sleep(Math.min(200, Math.max(1, timeout.toMillis())));
        }
    }

    /**
     * Optional source-event budget applies only to the supported Sysbench transactional write
     * workload.
     */
    public static Map<String, Object> check(Path directory, Long sourceEvents) throws IOException {
        var verified = open(directory);
        if (sourceEvents != null) {
            require(
                    verified.manifest().has("source_evidence")
                            && verified.manifest()
                                    .getAsJsonObject("source_evidence")
                                    .has("benchmark")
                            && "sysbench"
                                    .equals(
                                            verified.manifest()
                                                    .getAsJsonObject("source_evidence")
                                                    .get("benchmark")
                                                    .getAsString()),
                    "Source-event validation requires a Sysbench CDC input");
            require(
                    sourceEvents > 0
                            && sourceEvents
                                    == number(
                                            verified.manifest().getAsJsonObject("source_evidence"),
                                            "completed_source_events"),
                    "Sysbench completed source events differ from the requested budget");
        }
        return Map.of(
                "status",
                "passed",
                "counts",
                verified.counts(),
                "manifest_sha256",
                verified.manifestSha256());
    }

    static void requireSysbenchEvents(Counts counts, long businessTransactions, long events)
            throws IOException {
        require(events > 0, "Sysbench source events must be positive");
        require(
                counts.markers() == 1 && businessTransactions == events,
                "Sysbench captured business transactions differ from completed source events: expected="
                        + events
                        + ", business transactions="
                        + businessTransactions);
    }

    static Verified open(Path directory) throws IOException {
        return open(directory, true);
    }

    /** Descriptor/size checks only. Replay validates and hashes CDC frames while consuming them. */
    static Verified bind(Path directory) throws IOException {
        return open(directory, false);
    }

    private static Verified open(Path directory, boolean contents) throws IOException {
        directory = directory.toRealPath();
        var manifest = manifest(directory);
        try {
            Counts counts;
            if (contents) counts = validate(directory, manifest.document());
            else {
                descriptors(directory, manifest.document(), false);
                counts = declaredCounts(manifest.document());
            }
            return new Verified(directory, manifest.document(), counts, manifest.sha256());
        } catch (RuntimeException malformed) {
            throw new IOException("Invalid CDC input manifest: " + directory, malformed);
        }
    }

    private static Counts declaredCounts(JsonObject document) throws IOException {
        var declared = document.getAsJsonObject("counts");
        require(
                declared != null
                        && declared.keySet()
                                .equals(
                                        java.util.Set.of(
                                                "transactions",
                                                "changes",
                                                "businessChanges",
                                                "markers")),
                "CDC input requires the four common counters");
        var counts =
                new Counts(
                        number(declared, "transactions"),
                        number(declared, "changes"),
                        number(declared, "businessChanges"),
                        number(declared, "markers"));
        require(
                counts.changes() == Math.addExact(counts.businessChanges(), counts.markers())
                        && counts.markers() <= counts.transactions(),
                "Inconsistent CDC input counters");
        return counts;
    }

    private static Long sourceEvents(JsonObject document) throws IOException {
        var source = document.getAsJsonObject("source_evidence");
        if (source != null
                && source.has("benchmark")
                && source.get("benchmark").getAsString().equals("sysbench")) {
            long events = number(source, "completed_source_events");
            require(events > 0, "Sysbench source events must be positive");
            return events;
        }
        require(
                source == null || !source.has("completed_source_events"),
                "Completed source events require Sysbench evidence");
        return null;
    }

    private static void verifyCounts(JsonObject document, Observed actual) throws IOException {
        require(actual.counts().equals(declaredCounts(document)), "CDC input count mismatch");
        Long events = sourceEvents(document);
        if (events != null)
            requireSysbenchEvents(actual.counts(), actual.businessTransactions(), events);
    }

    private static Counts validate(Path directory, JsonObject document) throws IOException {
        var tables = descriptors(directory, document, true);
        var actual = new Counts(0, 0, 0, 0);
        long businessTransactions = 0;
        for (var item : document.getAsJsonArray("cdc_files")) {
            var file = item.getAsJsonObject();
            Observed observed;
            try {
                observed =
                        scan(
                                resolve(directory, file.get("path").getAsString()),
                                file,
                                tables,
                                null);
            } catch (IOException failure) {
                throw failure;
            } catch (RuntimeException failure) {
                throw failure;
            } catch (Exception impossible) {
                throw new IOException("Unexpected CDC validation failure", impossible);
            }
            actual = actual.plus(observed.counts());
            businessTransactions =
                    Math.addExact(businessTransactions, observed.businessTransactions());
        }
        verifyCounts(document, new Observed(actual, businessTransactions));
        return actual;
    }

    private static Map<String, Table> descriptors(
            Path directory, JsonObject document, boolean baselineHashes) throws IOException {
        require(
                document.get("kind").getAsString().equals("pixels_cdc_input")
                        && document.get("status").getAsString().equals("complete"),
                "Unpublished or unsupported CDC input");
        var tables = CsvInput.validateBaseline(directory, document, baselineHashes);
        var counts = declaredCounts(document);
        sourceEvents(document);
        var paths = new java.util.HashSet<String>();
        var inventory = document.getAsJsonArray("cdc_files");
        require(inventory != null && !inventory.isEmpty(), "Missing closed CDC files");
        long transactions = 0;
        int number = 0;
        for (var item : inventory) {
            var file = item.getAsJsonObject();
            String name = file.get("path").getAsString();
            require(
                    name.equals("cdc/" + String.format("%08d.proto", number++)),
                    "Missing, repeated or unordered CDC file: " + name);
            paths.add(name);
            require(
                    Files.size(resolve(directory, name)) == number(file, "bytes"),
                    "CDC file size differs: " + name);
            require(
                    file.get("sha256").getAsString().matches("[a-f0-9]{64}"),
                    "Invalid CDC file digest");
            long count = number(file, "transactions");
            require(count > 0, "CDC file has no transactions");
            transactions = Math.addExact(transactions, count);
        }
        require(transactions == counts.transactions(), "CDC inventory transaction count differs");
        try (var files = Files.list(directory.resolve("cdc"))) {
            for (Path path :
                    files.filter(p -> p.getFileName().toString().endsWith(".proto")).toList())
                require(paths.contains("cdc/" + path.getFileName()), "Unlisted CDC file: " + path);
        }
        return tables;
    }

    private static Observed scan(
            Path path, JsonObject file, Map<String, Table> tables, Selection selection)
            throws Exception {
        long length = Files.size(path);
        require(length == number(file, "bytes"), "CDC file size differs: " + path);
        var digest = Digests.digest();
        long remaining = length, rows = 0, transactions = 0, changes = 0, business = 0, markers = 0;
        long businessTransactions = 0;
        String transaction = null;
        var tableCounts = new HashMap<String, Long>();
        try (var input =
                new DataInputStream(
                        new BufferedInputStream(
                                new DigestInputStream(Files.newInputStream(path), digest),
                                1 << 16))) {
            while (remaining != 0) {
                require(remaining >= 8, "Truncated CDC frame header");
                int key = input.readInt(), size = input.readInt();
                remaining -= 8;
                require(
                        size >= 0 && size <= MAX_FRAME && size <= remaining,
                        "Invalid or truncated CDC frame");
                byte[] bytes = input.readNBytes(size);
                require(bytes.length == size, "CDC file truncated while reading");
                remaining -= size;
                boolean begin = false, end = false, marker = false;
                if (key == -1) {
                    var metadata = SinkProto.TransactionMetadata.parseFrom(bytes);
                    require(!metadata.getId().isBlank(), "Missing CDC transaction ID");
                    if (metadata.getStatus() == SinkProto.TransactionStatus.BEGIN) {
                        require(transaction == null, "Nested CDC BEGIN");
                        transaction = metadata.getId();
                        begin = true;
                        rows = 0;
                        tableCounts.clear();
                    } else {
                        require(
                                metadata.getStatus() == SinkProto.TransactionStatus.END
                                        && metadata.getId().equals(transaction)
                                        && metadata.getEventCount() == rows,
                                "Missing BEGIN or wrong CDC END count");
                        var expected = new HashMap<String, Long>();
                        for (var table : metadata.getDataCollectionsList())
                            require(
                                    table.getEventCount() > 0
                                            && expected.put(
                                                            table.getDataCollection(),
                                                            table.getEventCount())
                                                    == null,
                                    "Invalid CDC table count");
                        require(
                                expected.equals(tableCounts),
                                "CDC transaction table counts differ");
                        long markerRows = tableCounts.getOrDefault("public.sibench_marker", 0L);
                        require(
                                markerRows == 0 || markerRows == 1 && rows == 1,
                                "CDC marker must be a standalone single-row transaction");
                        if (rows > 0 && markerRows == 0) businessTransactions++;
                        end = true;
                        transactions++;
                        changes = Math.addExact(changes, rows);
                        transaction = null;
                    }
                } else {
                    var row = SinkProto.RowRecord.parseFrom(bytes);
                    var source = row.getSource();
                    Table table = tables.get(source.getTable());
                    require(
                            source.getDb().equals("postgres")
                                    && source.getSchema().equals("public")
                                    && table != null
                                    && key == table.id(),
                            "CDC row/schema table binding differs");
                    var tx = row.getTransaction();
                    String collection = "public." + source.getTable();
                    long tableOrder = tableCounts.merge(collection, 1L, Math::addExact);
                    require(
                            transaction != null
                                    && tx.getId().equals(transaction)
                                    && tx.getTotalOrder() == ++rows
                                    && tx.getDataCollectionOrder() == tableOrder,
                            "CDC row identity/order differs");
                    boolean before =
                            row.getOp() == SinkProto.OperationType.UPDATE
                                    || row.getOp() == SinkProto.OperationType.DELETE;
                    boolean after =
                            row.getOp() == SinkProto.OperationType.UPDATE
                                    || row.getOp() == SinkProto.OperationType.INSERT;
                    require(before || after, "Unsupported CDC row operation");
                    require(
                            row.hasBefore() == before && row.hasAfter() == after,
                            "Missing or unexpected CDC row image");
                    if (before)
                        require(
                                row.getBefore().getValuesCount() == table.columns(),
                                "CDC before-image columns differ");
                    if (after)
                        require(
                                row.getAfter().getValuesCount() == table.columns(),
                                "CDC after-image columns differ");
                    marker = source.getTable().equals("sibench_marker");
                    if (marker) markers++;
                    else business++;
                }
                if (selection != null) selection.frame(key, bytes, begin, end, marker);
            }
            require(input.read() == -1, "CDC file grew while reading");
        }
        require(transaction == null, "Incomplete CDC transaction at file end");
        require(
                transactions > 0 && transactions == number(file, "transactions"),
                "CDC file transaction count differs");
        require(
                java.util.HexFormat.of()
                        .formatHex(digest.digest())
                        .equals(file.get("sha256").getAsString()),
                "CDC file digest differs");
        return new Observed(
                new Counts(transactions, changes, business, markers), businessTransactions);
    }

    private static void require(boolean valid, String message) throws IOException {
        if (!valid) throw new IOException(message);
    }
}
