package org.sibench.pixels;

import io.pixelsdb.pixels.core.PixelsFooterCache;
import io.pixelsdb.pixels.core.PixelsReaderImpl;
import io.pixelsdb.pixels.core.PixelsWriterImpl;
import io.pixelsdb.pixels.core.TypeDescription;
import io.pixelsdb.pixels.core.encoding.EncodingLevel;
import io.pixelsdb.pixels.core.reader.PixelsReaderOption;
import io.pixelsdb.pixels.core.utils.PrimaryKeyBytes;
import io.pixelsdb.pixels.core.vector.IntColumnVector;
import io.pixelsdb.pixels.core.vector.LongColumnVector;
import io.pixelsdb.pixels.storage.localfs.LocalFS;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Actual Pixels column vectors, file encoding and primary-key bytes, checked against PG
 * observations.
 */
public final class IdentifierColumnarProbe {
    public static void main(String[] args) throws Exception {
        Path work = Path.of(args[0]);
        Path output = Files.createTempDirectory(work, "columnar-");
        var expected = new LinkedHashMap<String, Map<String, Long>>();
        for (String line : Files.readAllLines(work.resolve("postgres-identifiers.tsv"))) {
            String[] fields = line.split("\t");
            expected.computeIfAbsent(fields[0], ignored -> new LinkedHashMap<>())
                    .put(fields[1], Long.parseLong(fields[2]));
        }
        int checked = 0, tables = 0;
        for (String line : Files.readAllLines(work.resolve("pixels-schema.tsv"))) {
            String[] fields = line.split("\t");
            if (fields[0].equals("sibench_marker")) continue;
            var ids = expected.remove(fields[0]);
            if (ids == null)
                throw new AssertionError("Missing PostgreSQL observations for " + fields[0]);
            var schema = TypeDescription.fromString("struct<" + fields[2].replace(';', ',') + ">");
            var batch = schema.createRowBatchWithHiddenColumn(8);
            String[] values =
                    Files.readString(work.resolve("pixels-load/" + fields[0] + "/part-000000.tbl"))
                            .stripTrailing()
                            .split("\\|", -1);
            for (int i = 0; i < values.length; i++) {
                if (values[i].equals("\\N")) batch.cols[i].addNull();
                else batch.cols[i].add(values[i]);
            }
            batch.cols[values.length].add(1L);
            batch.size = 1;
            String file = output.resolve(fields[0] + ".pxl").toUri().toString();
            var storage = new LocalFS();
            try {
                try (var writer =
                        PixelsWriterImpl.newBuilder()
                                .setStorage(storage)
                                .setPath(file)
                                .setSchema(schema)
                                .setHasHiddenColumn(true)
                                .setPixelStride(8)
                                .setRowGroupSize(1 << 20)
                                .setBlockSize(1 << 20)
                                .setReplication((short) 1)
                                .setBlockPadding(false)
                                .setEncodingLevel(EncodingLevel.EL2)
                                .setNullsPadding(false)
                                .setCompressionBlockSize(1)
                                .build()) {
                    writer.addRowBatch(batch);
                }
                try (var reader =
                                PixelsReaderImpl.newBuilder()
                                        .setStorage(storage)
                                        .setPath(file)
                                        .setEnableCache(false)
                                        .setPixelsFooterCache(new PixelsFooterCache())
                                        .build();
                        var records =
                                reader.read(
                                        new PixelsReaderOption()
                                                .includeCols(
                                                        schema.getFieldNames()
                                                                .toArray(String[]::new))
                                                .tolerantSchemaEvolution(false))) {
                    var actual = records.readBatch(8);
                    if (actual.size != 1) throw new AssertionError("Expected one row in " + file);
                    for (var id : ids.entrySet()) {
                        int column = schema.getFieldNames().indexOf(id.getKey());
                        var category =
                                fields[0].equals("transfer") && id.getKey().equals("id")
                                        ? TypeDescription.Category.LONG
                                        : TypeDescription.Category.INT;
                        long value;
                        if (actual.cols[column] instanceof LongColumnVector vector)
                            value = vector.vector[0];
                        else if (actual.cols[column] instanceof IntColumnVector vector)
                            value = vector.vector[0];
                        else
                            throw new AssertionError(
                                    "Non-integer identifier vector: "
                                            + fields[0]
                                            + "."
                                            + id.getKey());
                        if (reader.getFileSchema().getChildren().get(column).getCategory()
                                        != category
                                || value != id.getValue())
                            throw new AssertionError(
                                    "Identifier changed: " + fields[0] + "." + id.getKey());
                        checked++;
                    }
                    int key = schema.getFieldNames().indexOf(fields[1]);
                    byte[] bytes =
                            PrimaryKeyBytes.fromColumnVectors(
                                    List.of(schema.getChildren().get(key)),
                                    actual.cols,
                                    new int[] {key},
                                    0);
                    boolean transferId = fields[0].equals("transfer");
                    if (bytes.length != (transferId ? Long.BYTES : Integer.BYTES)
                            || (transferId
                                            ? ByteBuffer.wrap(bytes).getLong()
                                            : ByteBuffer.wrap(bytes).getInt())
                                    != ids.get(fields[1]))
                        throw new AssertionError("Primary key encoding changed: " + fields[0]);
                    if (records.readBatch(8).size != 0)
                        throw new AssertionError("Unexpected extra row in " + file);
                }
            } finally {
                storage.close();
            }
            tables++;
        }
        if (tables != 8 || checked != 18 || !expected.isEmpty())
            throw new AssertionError("Incomplete identifier coverage");
        System.out.println(
                "PASSED: 8 Pixels files, 1 bigint and 17 int identifier columns and 8 primary keys match PostgreSQL");
        System.exit(0);
    }
}
