package com.altanarmagan.datalake;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.csv.CSVRecord;

import com.altanarmagan.datalake.Validation.RawRow;
import com.altanarmagan.datalake.Validation.ValidRow;
import com.altanarmagan.datalake.storage.Storage;

import blue.strategic.parquet.ParquetWriter;

/**
 * Ingests one order export: raw CSV in, partitioned Parquet + quarantine + report out.
 *
 * <pre>
 * curated/orders/dt=2026-12-01/orders_2026-12-01.parquet   clean rows, one folder per order date
 * quarantine/orders/orders_2026-12-01_rejected_rows.csv     invalid rows with the reason
 * quarantine/orders/orders_2026-12-01.csv                   the whole file, if it failed the quality gate
 * reports/orders/orders_2026-12-01.json                     what happened, for monitoring and debugging
 * </pre>
 */
public final class Pipeline {

    public static final double DEFAULT_MAX_REJECT_RATE = 0.2;

    private Pipeline() {
    }

    public static String curatedKey(LocalDate orderDate, String stem) {
        return "curated/" + Schema.DATASET + "/dt=" + orderDate + "/" + stem + ".parquet";
    }

    public static String reportKey(String stem) {
        return "reports/" + Schema.DATASET + "/" + stem + ".json";
    }

    static String rejectedRowsKey(String stem) {
        return "quarantine/" + Schema.DATASET + "/" + stem + "_rejected_rows.csv";
    }

    static String quarantinedFileKey(String stem) {
        return "quarantine/" + Schema.DATASET + "/" + stem + ".csv";
    }

    /** Processes one export file. Safe to run again for the same file: outputs are replaced, not duplicated. */
    public static IngestionReport ingestFile(Storage source, String key, Storage lake, double maxRejectRate) {
        long started = System.nanoTime();
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.SECONDS);
        String stem = stem(key);
        IngestionReport report = new IngestionReport(key, now.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
        byte[] rawBytes = source.readBytes(key);

        ParsedCsv csv;
        try {
            csv = parse(rawBytes);
        } catch (CharacterCodingException e) {
            return rejectFile(report, lake, stem, rawBytes, started, "unreadable CSV: the file is not valid UTF-8");
        } catch (IllegalArgumentException | IllegalStateException | UncheckedIOException e) {
            return rejectFile(report, lake, stem, rawBytes, started, "unreadable CSV: " + e.getMessage());
        }

        List<String> missing = Validation.missingColumns(csv.header());
        if (!missing.isEmpty()) {
            return rejectFile(report, lake, stem, rawBytes, started, "missing columns: " + String.join(", ", missing));
        }
        report.rowsRead = csv.rows().size();
        if (report.rowsRead == 0) {
            return rejectFile(report, lake, stem, rawBytes, started, "file has no data rows");
        }

        Validation.Result result = Validation.validate(csv.rows());
        report.rowsValid = result.valid().size();
        report.rowsRejected = result.rejected().size();
        report.rejectionReasons = countReasons(result.rejected());

        double rejectRate = (double) report.rowsRejected / report.rowsRead;
        if (rejectRate > maxRejectRate) {
            return rejectFile(report, lake, stem, rawBytes, started, String.format(
                    "%d%% of rows are invalid (limit %d%%); the export looks broken",
                    Math.round(rejectRate * 100), Math.round(maxRejectRate * 100)));
        }

        List<String> previousPartitions = previousPartitions(lake, stem);

        // One Parquet file per order date: late orders from the day before land in the right folder
        Map<LocalDate, List<ValidRow>> byDate = new TreeMap<>(result.valid().stream()
                .collect(Collectors.groupingBy(r -> r.orderTs().toLocalDate())));
        long ingestedAtMillis = now.toLocalDateTime().toInstant(ZoneOffset.UTC).toEpochMilli();
        for (Map.Entry<LocalDate, List<ValidRow>> day : byDate.entrySet()) {
            byte[] parquet = ParquetFiles.write(day.getValue(), key, ingestedAtMillis);
            lake.writeBytes(curatedKey(day.getKey(), stem), parquet, "application/vnd.apache.parquet");
            report.partitions.add(day.getKey().toString());
        }

        // A re-processed file may no longer contain some dates: remove what it wrote last time
        TreeSet<String> stale = new TreeSet<>(previousPartitions);
        stale.removeAll(report.partitions);
        for (String date : stale) {
            lake.delete(curatedKey(LocalDate.parse(date), stem));
        }

        if (report.rowsRejected > 0) {
            lake.writeBytes(rejectedRowsKey(stem), rejectedRowsCsv(csv.header(), result.rejected()), "text/csv");
            report.message = report.rowsRejected + " invalid rows moved to quarantine";
        } else {
            lake.delete(rejectedRowsKey(stem));
            report.message = "all rows valid";
        }
        return finish(report, lake, stem, started);
    }

    private static IngestionReport rejectFile(IngestionReport report, Storage lake, String stem, byte[] rawBytes,
                                              long started, String message) {
        // The original file is kept for investigation; data already in the lake is left untouched
        report.status = IngestionReport.REJECTED_FILE;
        report.message = message;
        report.partitions = new ArrayList<>();
        lake.writeBytes(quarantinedFileKey(stem), rawBytes, "text/csv");
        return finish(report, lake, stem, started);
    }

    private static IngestionReport finish(IngestionReport report, Storage lake, String stem, long started) {
        report.durationMs = (System.nanoTime() - started) / 1_000_000;
        lake.writeBytes(reportKey(stem), Json.pretty(report).getBytes(StandardCharsets.UTF_8), "application/json");
        return report;
    }

    private static List<String> previousPartitions(Storage lake, String stem) {
        if (!lake.exists(reportKey(stem))) {
            return List.of();
        }
        IngestionReport previous = Json.read(lake.readBytes(reportKey(stem)), IngestionReport.class);
        return previous.succeeded() && previous.partitions != null ? previous.partitions : List.of();
    }

    /** Most frequent reason first, ties in alphabetical order. */
    private static Map<String, Integer> countReasons(List<Validation.RejectedRow> rejected) {
        Map<String, Integer> counts = new HashMap<>();
        rejected.forEach(r -> counts.merge(r.reason(), 1, Integer::sum));
        return counts.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue(Comparator.reverseOrder())
                        .thenComparing(Map.Entry.comparingByKey()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue, (a, b) -> a, LinkedHashMap::new));
    }

    static String stem(String key) {
        String name = key.substring(key.lastIndexOf('/') + 1);
        int dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    record ParsedCsv(List<String> header, List<RawRow> rows) {
    }

    /** The data rows of an export, as the pipeline reads them (used by the local tools and tests). */
    public static List<RawRow> parseRows(byte[] csv) {
        try {
            return parse(csv).rows();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("not valid UTF-8", e);
        }
    }

    static ParsedCsv parse(byte[] bytes) throws CharacterCodingException {
        String text = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
        if (text.startsWith("\uFEFF")) {
            text = text.substring(1);   // byte order mark written by Excel
        }
        CSVFormat format = CSVFormat.DEFAULT.builder()
                .setHeader()
                .setSkipHeaderRecord(true)
                .setIgnoreEmptyLines(true)
                .get();
        try (CSVParser parser = CSVParser.parse(new StringReader(text), format)) {
            List<String> header = parser.getHeaderNames().stream().map(String::strip).toList();
            List<RawRow> rows = new ArrayList<>();
            long line = 2;   // line 1 is the header
            for (CSVRecord record : parser) {
                Map<String, String> values = new HashMap<>();
                List<String> original = record.toList();
                for (int i = 0; i < header.size(); i++) {
                    values.put(header.get(i), i < original.size() ? original.get(i) : "");
                }
                rows.add(new RawRow(line++, values, original));
            }
            return new ParsedCsv(header, rows);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] rejectedRowsCsv(List<String> header, List<Validation.RejectedRow> rejected) {
        StringWriter out = new StringWriter();
        List<String> columns = new ArrayList<>(List.of("line_number", "rejection_reason"));
        columns.addAll(header);
        try (CSVPrinter printer = new CSVPrinter(out, CSVFormat.DEFAULT.builder().setRecordSeparator("\n").get())) {
            printer.printRecord(columns);
            for (Validation.RejectedRow row : rejected) {
                List<Object> record = new ArrayList<>();
                record.add(row.lineNumber());
                record.add(row.reason());
                for (int i = 0; i < header.size(); i++) {
                    record.add(i < row.originalValues().size() ? row.originalValues().get(i) : "");
                }
                printer.printRecord(record);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Writes curated rows as one Snappy-compressed Parquet file. */
    static final class ParquetFiles {

        private ParquetFiles() {
        }

        static byte[] write(List<ValidRow> rows, String sourceFile, long ingestedAtMillis) {
            Path dir = null;
            try {
                dir = Files.createTempDirectory("lake");
                Path file = dir.resolve("part.parquet");
                try (ParquetWriter<ValidRow> writer = ParquetWriter.writeFile(Schema.PARQUET_SCHEMA, file.toFile(),
                        (row, out) -> {
                            out.write("order_id", row.orderId());
                            out.write("order_ts", row.orderTs().toInstant(ZoneOffset.UTC).toEpochMilli());
                            out.write("customer_id", row.customerId());
                            out.write("city", row.city());
                            out.write("category", row.category());
                            out.write("product_id", row.productId());
                            out.write("quantity", row.quantity());
                            out.write("unit_price", row.unitPrice().unscaledValue().longValueExact());
                            out.write("gross_amount", row.grossAmount().unscaledValue().longValueExact());
                            out.write("currency", row.currency());
                            out.write("payment_method", row.paymentMethod());
                            out.write("channel", row.channel());
                            out.write("status", row.status());
                            out.write("source_file", sourceFile);
                            out.write("ingested_at", ingestedAtMillis);
                        })) {
                    for (ValidRow row : rows) {
                        writer.write(row);
                    }
                }
                return Files.readAllBytes(file);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } finally {
                deleteQuietly(dir);
            }
        }

        private static void deleteQuietly(Path dir) {
            if (dir == null) {
                return;
            }
            try (var files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            } catch (IOException ignored) {
                // a leftover temporary file is not worth failing the ingestion for
            }
        }
    }
}
