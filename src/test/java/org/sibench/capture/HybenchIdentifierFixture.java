package org.sibench.capture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/** Eight hand-written rows with SF1000 identifiers: only transfer.id exceeds the int range. */
final class HybenchIdentifierFixture {
    static final Map<String, Map<String, Long>> IDS =
            Map.of(
                    "customer", Map.of("custid", 300_000_000L, "companyid", 302_000_000L),
                    "company", Map.of("companyid", 302_000_000L),
                    "savingaccount", Map.of("accountid", 300_000_000L, "userid", 300_000_000L),
                    "checkingaccount", Map.of("accountid", 300_000_000L, "userid", 300_000_000L),
                    "transfer",
                            Map.of(
                                    "id",
                                    6_000_000_000L,
                                    "sourceid",
                                    302_000_000L,
                                    "targetid",
                                    300_000_000L),
                    "checking",
                            Map.of(
                                    "id",
                                    600_000_000L,
                                    "sourceid",
                                    302_000_000L,
                                    "targetid",
                                    300_000_000L),
                    "loanapps", Map.of("id", 600_000_000L, "applicantid", 300_000_000L),
                    "loantrans",
                            Map.of(
                                    "id",
                                    600_000_000L,
                                    "applicantid",
                                    300_000_000L,
                                    "appid",
                                    600_000_000L));

    static void write(Path directory) throws Exception {
        var rows =
                Map.of(
                        "customer.csv",
                                "300000000,302000000,female,Alice,30,123,Province,City,1000,1,1,1,0,2023-01-01,2023-01-02 00:00:00",
                        "company.csv",
                                "302000000,Acme,software_IT,10,100000,123,Province,City,1,1,1,0,2023-01-01,2023-01-02 00:00:00",
                        "savingAccount.csv", "300000000,300000000,2000,0,2023-01-01 00:00:00,",
                        "checkingAccount.csv", "300000000,300000000,2000,0,2023-01-01 00:00:00",
                        "transfer.csv",
                                "6000000000,302000000,300000000,50,salary ,2023-01-01 00:00:00,",
                        "checking.csv",
                                "600000000,302000000,300000000,50,transfer,2023-01-01 00:00:00",
                        "loanApps.csv",
                                "600000000,300000000,100,30,under_review,2023-01-01 00:00:00",
                        "loanTrans.csv",
                                "600000000,300000000,600000000,100,accept,2023-01-01 00:00:00,30,,0");
        for (var row : rows.entrySet())
            Files.writeString(directory.resolve(row.getKey()), row.getValue() + "\n");
    }
}
