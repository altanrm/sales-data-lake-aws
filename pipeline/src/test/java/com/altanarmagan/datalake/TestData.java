package com.altanarmagan.datalake;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import blue.strategic.parquet.Hydrator;
import blue.strategic.parquet.ParquetReader;

/** Small helpers to build export files and read Parquet output in tests. */
final class TestData {

    static final String HEADER = String.join(",", Schema.REQUIRED_COLUMNS);

    private TestData() {
    }

    /** A valid export line; override single fields with "column=value" pairs. */
    static String line(String... overrides) {
        Map<String, String> v = new LinkedHashMap<>();
        v.put("order_id", "ORD-1");
        v.put("order_ts", "2026-12-01 10:15:00");
        v.put("customer_id", "C000001");
        v.put("city", "İstanbul");
        v.put("category", "Books");
        v.put("product_id", "BOO-0001");
        v.put("quantity", "2");
        v.put("unit_price", "149.90");
        v.put("currency", "TRY");
        v.put("payment_method", "card");
        v.put("channel", "web");
        v.put("status", "completed");
        for (String o : overrides) {
            int eq = o.indexOf('=');
            v.put(o.substring(0, eq), o.substring(eq + 1));
        }
        return v.values().stream().map(TestData::quote).collect(Collectors.joining(","));
    }

    private static String quote(String value) {
        return value.contains(",") || value.contains("\"") ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
    }

    static byte[] csv(String... lines) {
        return (HEADER + "\n" + String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8);
    }

    /** Raw rows for Validation, as the pipeline would read them from a file. */
    static List<Validation.RawRow> rows(String... lines) {
        try {
            return Pipeline.parse(csv(lines)).rows();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static List<Map<String, Object>> readParquet(byte[] parquet) {
        try {
            Path file = Files.createTempFile("read", ".parquet");
            Files.write(file, parquet);
            try (var stream = ParquetReader.streamContent(file.toFile(), new Hydrator<Map<String, Object>, Map<String, Object>, String[]>() {
                @Override
                public Map<String, Object> start() {
                    return new HashMap<>();
                }

                @Override
                public Map<String, Object> add(Map<String, Object> row, String[] column, Object value) {
                    row.put(column[0], value);
                    return row;
                }

                @Override
                public Map<String, Object> finish(Map<String, Object> row) {
                    return row;
                }
            })) {
                return new ArrayList<>(stream.toList());
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
