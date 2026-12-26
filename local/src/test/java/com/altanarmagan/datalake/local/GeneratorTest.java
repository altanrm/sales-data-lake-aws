package com.altanarmagan.datalake.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.altanarmagan.datalake.Validation;

class GeneratorTest {

    private static final LocalDate DAY = LocalDate.of(2026, 12, 5);   // a Saturday

    @Test
    void theSameSeedGivesTheSameFiles(@TempDir Path a, @TempDir Path b) throws Exception {
        new Generator(7).generate(a, DAY, 3, null);
        new Generator(7).generate(b, DAY, 3, null);
        for (String name : List.of("orders_2026-12-05.csv", "orders_2026-12-06.csv", "orders_2026-12-07.csv")) {
            assertEquals(Files.readString(a.resolve(name)), Files.readString(b.resolve(name)), name);
        }
    }

    @Test
    void aNormalDayHasAFewPercentInvalidRows() {
        List<Map<String, String>> rows = new Generator(42).generateDay(DAY, 0.03);
        double invalid = rejectRate(rows);
        assertTrue(rows.size() > 300, "a Saturday should have several hundred lines, got " + rows.size());
        assertTrue(invalid > 0 && invalid < 0.08, "invalid share " + invalid);
    }

    @Test
    void theBrokenDayIsOverTheQualityGateLimit() {
        assertTrue(rejectRate(new Generator(42).generateDay(DAY, 0.45)) > 0.2);
    }

    @Test
    void someOrdersArriveOneDayLate() {
        List<Map<String, String>> rows = new Generator(42).generateDay(DAY, 0.0);
        assertTrue(rows.stream().anyMatch(r -> r.get("order_ts").startsWith("2026-12-04 23:")));
    }

    private static double rejectRate(List<Map<String, String>> rows) {
        List<Validation.RawRow> raw = new java.util.ArrayList<>();
        long line = 2;
        for (Map<String, String> row : rows) {
            raw.add(new Validation.RawRow(line++, row, List.copyOf(row.values())));
        }
        return (double) Validation.validate(raw).rejected().size() / rows.size();
    }
}
