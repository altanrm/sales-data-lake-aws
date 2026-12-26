package com.altanarmagan.datalake.local;

import java.io.IOException;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.altanarmagan.datalake.IngestionReport;
import com.altanarmagan.datalake.Pipeline;
import com.altanarmagan.datalake.Schema;
import com.altanarmagan.datalake.storage.LocalStorage;

/**
 * Runs the whole pipeline on your own computer, no AWS account needed.
 *
 * <pre>
 * java -jar local/target/datalake.jar generate
 * java -jar local/target/datalake.jar ingest
 * java -jar local/target/datalake.jar report
 * java -jar local/target/datalake.jar query "SELECT city, COUNT(*) AS lines FROM orders GROUP BY city"
 * </pre>
 */
public final class Cli {

    private static final String USAGE = """
            Sales data lake, local mode

            Commands:
              generate [--out data/raw] [--start 2026-12-01] [--days 14] [--seed 42] [--broken-day 9]
                  create synthetic daily order exports (--broken-day -1: no broken export)
              ingest [source folder, default data/raw] [--lake data/lake] [--max-reject-rate 0.2]
                  validate the exports and write them to the lake
              report [--lake data/lake] [--queries queries]
                  run the SQL reports in queries/ with DuckDB
              query "<sql>" [--lake data/lake]
                  run your own SQL against the 'orders' table
            """;

    private Cli() {
    }

    public static void main(String[] args) {
        // System.out already uses the terminal's encoding, so "İstanbul" also prints correctly in a Windows console
        System.exit(run(args, System.out, System.err));
    }

    public static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length == 0 || args[0].equals("--help") || args[0].equals("-h")) {
            out.print(USAGE);
            return args.length == 0 ? 2 : 0;
        }
        Map<String, String> options = new HashMap<>();
        List<String> positional = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            if (args[i].startsWith("--") && i + 1 < args.length) {
                options.put(args[i].substring(2), args[++i]);
            } else {
                positional.add(args[i]);
            }
        }
        try {
            return switch (args[0]) {
                case "generate" -> generate(options, out);
                case "ingest" -> ingest(positional, options, out, err);
                case "report" -> report(options, out);
                case "query" -> query(positional, options, out, err);
                default -> {
                    err.println("Unknown command: " + args[0]);
                    out.print(USAGE);
                    yield 2;
                }
            };
        } catch (IOException | SQLException e) {
            err.println("Error: " + e.getMessage());
            return 1;
        }
    }

    private static int generate(Map<String, String> o, PrintStream out) throws IOException {
        Path dir = Path.of(o.getOrDefault("out", "data/raw"));
        int brokenDay = Integer.parseInt(o.getOrDefault("broken-day", "9"));
        List<Path> paths = new Generator(Long.parseLong(o.getOrDefault("seed", "42"))).generate(
                dir, LocalDate.parse(o.getOrDefault("start", "2026-12-01")),
                Integer.parseInt(o.getOrDefault("days", "14")), brokenDay < 0 ? null : brokenDay);
        out.printf("Wrote %d daily exports to %s%n", paths.size(), dir);
        return 0;
    }

    private static int ingest(List<String> positional, Map<String, String> o, PrintStream out, PrintStream err)
            throws IOException {
        Path sourceDir = Path.of(positional.isEmpty() ? "data/raw" : positional.get(0));
        String lakeDir = o.getOrDefault("lake", "data/lake");
        double maxRejectRate = Double.parseDouble(o.getOrDefault("max-reject-rate", "0.2"));
        List<String> files;
        try (Stream<Path> list = Files.exists(sourceDir) ? Files.list(sourceDir) : Stream.empty()) {
            files = list.map(p -> p.getFileName().toString()).filter(n -> n.endsWith(".csv")).sorted().toList();
        }
        if (files.isEmpty()) {
            err.println("No CSV files in " + sourceDir);
            return 1;
        }
        LocalStorage source = new LocalStorage(sourceDir);
        LocalStorage lake = new LocalStorage(Path.of(lakeDir));
        int failed = 0;
        out.printf("%-26s %-14s %6s %6s %8s  %s%n", "file", "status", "rows", "valid", "rejected", "message");
        for (String name : files) {
            IngestionReport r = Pipeline.ingestFile(source, name, lake, maxRejectRate);
            if (!r.succeeded()) {
                failed++;
            }
            out.printf("%-26s %-14s %6d %6d %8d  %s%n", name, r.status, r.rowsRead, r.rowsValid, r.rowsRejected, r.message);
        }
        out.printf("%n%d files ingested, %d rejected. Lake: %s%n", files.size() - failed, failed, lakeDir);
        return 0;
    }

    private static int report(Map<String, String> o, PrintStream out) throws IOException, SQLException {
        Path queries = Path.of(o.getOrDefault("queries", "queries"));
        List<Path> files;
        try (Stream<Path> list = Files.list(queries)) {
            files = list.filter(p -> p.toString().endsWith(".sql")).sorted().toList();
        }
        try (Connection db = connect(Path.of(o.getOrDefault("lake", "data/lake")))) {
            for (Path file : files) {
                String name = file.getFileName().toString().replace(".sql", "");
                out.println("== " + name + " ==");
                out.println(table(db, Files.readString(file, StandardCharsets.UTF_8)));
            }
        }
        return 0;
    }

    private static int query(List<String> positional, Map<String, String> o, PrintStream out, PrintStream err)
            throws SQLException {
        if (positional.isEmpty()) {
            err.println("Usage: query \"<sql>\" [--lake data/lake]");
            return 2;
        }
        try (Connection db = connect(Path.of(o.getOrDefault("lake", "data/lake")))) {
            out.println(table(db, positional.get(0)));
        }
        return 0;
    }

    /** A DuckDB view over the curated Parquet files, named like the Athena table. */
    public static Connection connect(Path lake) throws SQLException {
        String pattern = lake.toAbsolutePath().resolve("curated").resolve(Schema.DATASET)
                .toString().replace('\\', '/') + "/*/*.parquet";
        Connection db = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement s = db.createStatement()) {
            s.execute("CREATE VIEW " + Schema.DATASET + " AS SELECT * FROM read_parquet('"
                    + pattern.replace("'", "''") + "', hive_partitioning = true)");
        }
        return db;
    }

    /** Runs a query and lays the result out as a right-aligned text table. */
    static String table(Connection db, String sql) throws SQLException {
        List<String[]> rows = new ArrayList<>();
        try (Statement s = db.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            ResultSetMetaData meta = rs.getMetaData();
            int n = meta.getColumnCount();
            String[] header = new String[n];
            for (int i = 0; i < n; i++) {
                header[i] = meta.getColumnLabel(i + 1);
            }
            rows.add(header);
            while (rs.next()) {
                String[] row = new String[n];
                for (int i = 0; i < n; i++) {
                    Object value = rs.getObject(i + 1);
                    row[i] = value instanceof BigDecimal d ? d.toPlainString() : String.valueOf(value);
                }
                rows.add(row);
            }
        }
        int[] widths = new int[rows.get(0).length];
        for (String[] row : rows) {
            for (int i = 0; i < row.length; i++) {
                widths[i] = Math.max(widths[i], row[i].length());
            }
        }
        StringBuilder text = new StringBuilder();
        for (String[] row : rows) {
            for (int i = 0; i < row.length; i++) {
                text.append(i == 0 ? "" : "  ").append(" ".repeat(widths[i] - row[i].length())).append(row[i]);
            }
            text.append('\n');
        }
        return text.toString();
    }
}
