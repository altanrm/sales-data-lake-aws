package com.altanarmagan.datalake.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.altanarmagan.datalake.Pipeline;
import com.altanarmagan.datalake.Validation;

/** End to end on a laptop: generate exports, ingest them, then check the SQL reports against plain Java. */
class CliTest {

    @TempDir
    static Path tmp;
    static Path raw;
    static Path lake;
    static String ingestOutput;

    @BeforeAll
    static void runPipeline() {
        raw = tmp.resolve("raw");
        lake = tmp.resolve("lake");
        assertEquals(0, Cli.run(new String[] {"generate", "--out", raw.toString(), "--days", "14"}, quiet(), quiet()));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(0, Cli.run(new String[] {"ingest", raw.toString(), "--lake", lake.toString()},
                new PrintStream(out, true, StandardCharsets.UTF_8), quiet()));
        ingestOutput = out.toString(StandardCharsets.UTF_8);
    }

    private static PrintStream quiet() {
        return new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8);
    }

    @Test
    void theBrokenExportIsStoppedAndTheOthersAreIngested() {
        assertTrue(ingestOutput.contains("orders_2026-12-10.csv      REJECTED_FILE"), ingestOutput);
        assertTrue(ingestOutput.contains("13 files ingested, 1 rejected."), ingestOutput);
    }

    @Test
    void everyReportRuns() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertEquals(0, Cli.run(new String[] {"report", "--lake", lake.toString()},
                new PrintStream(out, true, StandardCharsets.UTF_8), quiet()));
        String text = out.toString(StandardCharsets.UTF_8);
        for (String report : new String[] {"01_daily_revenue", "02_revenue_by_category", "03_top_cities", "04_return_rate_by_category"}) {
            assertTrue(text.contains("== " + report + " =="), report);
        }
    }

    @Test
    void revenueByCategoryMatchesASumInJava() throws Exception {
        Map<String, BigDecimal> expected = new HashMap<>();
        try (var files = Files.list(raw)) {
            for (Path file : files.sorted().toList()) {
                if (file.getFileName().toString().equals("orders_2026-12-10.csv")) {
                    continue;   // rejected by the quality gate, so not in the lake
                }
                var rows = Pipeline.parseRows(Files.readAllBytes(file));
                for (Validation.ValidRow row : Validation.validate(rows).valid()) {
                    if (row.status().equals("completed")) {
                        expected.merge(row.category(), row.grossAmount(), BigDecimal::add);
                    }
                }
            }
        }
        Map<String, BigDecimal> actual = new HashMap<>();
        try (Connection db = Cli.connect(lake);
             ResultSet rs = db.createStatement().executeQuery(Files.readString(Path.of("queries/02_revenue_by_category.sql")))) {
            while (rs.next()) {
                actual.put(rs.getString("category"), rs.getBigDecimal("revenue_try"));
            }
        }
        assertEquals(expected.keySet(), actual.keySet());
        expected.forEach((category, sum) -> assertEquals(0, sum.compareTo(actual.get(category)), category));
    }

    @Test
    void cityNamesAreUnifiedInTheLake() throws Exception {
        try (Connection db = Cli.connect(lake);
             ResultSet rs = db.createStatement().executeQuery("SELECT COUNT(DISTINCT city) FROM orders")) {
            rs.next();
            assertEquals(14, rs.getInt(1));
        }
    }

    @Test
    void anUnknownCommandShowsTheHelp() {
        assertEquals(2, Cli.run(new String[] {"deploy"}, quiet(), quiet()));
    }
}
