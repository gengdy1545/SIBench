package org.sibench.capture;

import static org.junit.Assert.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.sibench.schema.SourceSchema;

public class PixelsInputsTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void postgresTypesMapToPixelsTypesOrFail() throws Exception {
        assertEquals("int", PixelsSchema.type("integer"));
        assertEquals("bigint", PixelsSchema.type("bigint"));
        assertEquals("float", PixelsSchema.type("real"));
        assertEquals("char(6)", PixelsSchema.type("character(6)"));
        assertEquals("varchar", PixelsSchema.type("character varying"));
        assertEquals("varchar(64)", PixelsSchema.type("character varying(64)"));
        assertEquals("timestamp(6)", PixelsSchema.type("timestamp without time zone"));
        assertEquals("timestamp(3)", PixelsSchema.type("timestamp(3) without time zone"));
        assertEquals("decimal(15,2)", PixelsSchema.type("numeric(15,2)"));
        assertEquals(256, PixelsSchema.bound(0));
        assertEquals(256, PixelsSchema.bound(256));
        assertEquals(512, PixelsSchema.bound(257));
        assertThrows(IllegalArgumentException.class, () -> PixelsSchema.bound(70000));
        for (String unsupported :
                new String[] {
                    "numeric(10)", "numeric", "text", "timestamp with time zone", "boolean"
                })
            assertThrows(unsupported, IOException.class, () -> PixelsSchema.type(unsupported));
    }

    @Test
    public void csvDistinguishesNullQuotedEmptyCommasAndEscapedQuotes() throws Exception {
        assertEquals(
                Arrays.asList("1", null, "", "a,b", "a\"b", null),
                PixelsInputs.csv("1,,\"\",\"a,b\",\"a\"\"b\","));
        for (String bad : List.of("\"unclosed", "a\"b", "\"a\"b"))
            assertThrows(IOException.class, () -> PixelsInputs.csv(bad));
    }

    @Test
    public void hybenchTransferIdIsBigintAndOtherIdentifiersStayInt() throws Exception {
        Path csv = temporary.newFolder().toPath();
        HybenchIdentifierFixture.write(csv);
        var source = SourceSchema.hybench(InputFixtures.hybenchSource());
        Path output = temporary.getRoot().toPath().resolve("pixels");
        var prepared = PixelsInputs.prepare(source, csv, output, 2);
        for (var table : source.tables()) {
            String definition =
                    prepared.schema()
                            .text()
                            .lines()
                            .filter(line -> line.startsWith(table.name() + "\t"))
                            .findFirst()
                            .orElseThrow();
            assertEquals(
                    table.name().equals("transfer") ? "bigint" : "int",
                    prepared.schema().keyTypes().get(table.name()));
            var values =
                    Files.readString(output.resolve(table.name() + "/part-000000.tbl"))
                            .stripTrailing()
                            .split("\\|", -1);
            for (var id : HybenchIdentifierFixture.IDS.get(table.name()).entrySet()) {
                int ordinal =
                        table.columns().stream()
                                .map(SourceSchema.Column::name)
                                .toList()
                                .indexOf(id.getKey());
                boolean transferId = table.name().equals("transfer") && id.getKey().equals("id");
                assertEquals(
                        table.name() + "." + id.getKey(),
                        transferId ? "bigint" : "integer",
                        table.columns().get(ordinal).type());
                assertTrue(
                        definition.contains(id.getKey() + ":" + (transferId ? "bigint" : "int")));
                assertEquals(id.getValue().toString(), values[ordinal]);
            }
        }
        assertTrue(prepared.schema().text().contains("age:int"));
        assertTrue(prepared.schema().text().contains("amount:float"));
        assertTrue(prepared.schema().text().contains("duration:int"));
    }

    @Test
    public void shardsPreservePostgresNullAndCharSemanticsAndAllRows() throws Exception {
        Path csv = temporary.newFolder().toPath();
        InputFixtures.hybenchRows(csv);
        Files.writeString(
                csv.resolve("customer.csv"),
                Files.readString(csv.resolve("customer.csv"))
                        .replace(",2023-01-01,", ",2023-01-01 03:04:05.123,"));
        Files.writeString(
                csv.resolve("company.csv"),
                "2,\"\",\"a,b\",10,100000,123,Province,City,1,1,1,0,2023-01-01,2023-01-02 00:00:00\n");
        Files.writeString(
                csv.resolve("transfer.csv"),
                "10,2,1,50,salary       ,2023-01-01 00:00:00,\n11,2,1,60,salary,2023-01-01 00:00:00,\n12,2,1,70,,2023-01-01 00:00:00,\n");
        var source = SourceSchema.hybench(InputFixtures.hybenchSource());
        Path output = temporary.getRoot().toPath().resolve("pixels");
        var prepared = PixelsInputs.prepare(source, csv, output, 2);
        assertEquals(prepared, PixelsInputs.inspect(source, csv));
        assertEquals(3L, prepared.rows().get("transfer").longValue());
        try (var files = Files.list(output.resolve("transfer"))) {
            assertEquals(2, files.count());
        }
        assertEquals(
                List.of(
                        "10|2|1|50|salary    |2023-01-01 00:00:00|\\N",
                        "11|2|1|60|salary    |2023-01-01 00:00:00|\\N"),
                Files.readAllLines(output.resolve("transfer/part-000000.tbl")));
        assertTrue(
                Files.readString(output.resolve("company/part-000000.tbl")).startsWith("2||a,b|"));
        assertTrue(
                Files.readString(output.resolve("customer/part-000000.tbl"))
                        .contains("|2023-01-01|"));
        assertTrue(prepared.schema().text().contains("name:varchar(256)"));
        assertEquals("bigint", prepared.schema().keyTypes().get("sibench_marker"));
        for (String[] invalid :
                List.of(
                        new String[] {"company", "a,b", "a|b"},
                        new String[] {"customer", "2023-01-01", "2023-02-30"},
                        new String[] {"transfer", "salary       ", "salaryxxxxx"},
                        new String[] {"transfer", "10,2,1,50", "10,2,1"})) {
            Path file = csv.resolve(invalid[0] + ".csv");
            String original = Files.readString(file);
            Files.writeString(file, original.replace(invalid[1], invalid[2]));
            assertThrows(invalid[0], IOException.class, () -> PixelsInputs.inspect(source, csv));
            Path rejected = temporary.newFolder().toPath().resolve("rejected");
            assertThrows(
                    invalid[0],
                    IOException.class,
                    () -> PixelsInputs.prepare(source, csv, rejected, 2));
            Files.writeString(file, original);
        }
    }
}
