package com.altanarmagan.datalake.local;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.function.BiConsumer;

import com.altanarmagan.datalake.Schema;

/** Synthetic daily order exports for a fictional online shop, including the kind of errors real exports have. */
public final class Generator {

    private static final Map<String, Integer> CITY_WEIGHTS = linked(
            "İstanbul", 35, "Ankara", 12, "İzmir", 10, "Bursa", 6, "Antalya", 6, "Kocaeli", 5, "Adana", 4,
            "Konya", 4, "Gaziantep", 3, "Eskişehir", 3, "Mersin", 3, "Kayseri", 3, "Samsun", 3, "Trabzon", 3);

    /** category: number of products and a typical price in TRY. */
    private record Category(String name, int products, double typicalPrice) {
    }

    private static final List<Category> CATEGORIES = List.of(
            new Category("Electronics", 40, 4500), new Category("Home", 60, 650),
            new Category("Fashion", 80, 550), new Category("Books", 120, 180),
            new Category("Beauty", 50, 320), new Category("Sports", 45, 900),
            new Category("Grocery", 90, 120));

    /** Orders per hour of the day: quiet at night, busiest in the evening. */
    private static final double[] HOUR_WEIGHTS =
            {1, 1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 6, 7, 7, 6, 6, 6, 7, 8, 10, 11, 10, 7, 3};

    private static final List<BiConsumer<Map<String, String>, Random>> ERRORS = List.of(
            (row, rnd) -> row.put("customer_id", ""),
            (row, rnd) -> row.put("quantity", "-" + row.get("quantity")),
            (row, rnd) -> row.put("unit_price", "N/A"),
            (row, rnd) -> row.put("order_ts", row.get("order_ts").substring(0, 10) + " 25:61:00"),
            (row, rnd) -> row.put("status", "shipped?"),
            (row, rnd) -> row.put("currency", "USD"));

    private final Random random;

    public Generator(long seed) {
        this.random = new Random(seed);
    }

    /** Writes one orders_YYYY-MM-DD.csv per day. The export of day {@code brokenDay} (0-based) is corrupted. */
    public List<Path> generate(Path outDir, LocalDate start, int days, Integer brokenDay) throws IOException {
        Files.createDirectories(outDir);
        List<Path> paths = new ArrayList<>();
        for (int i = 0; i < days; i++) {
            LocalDate day = start.plusDays(i);
            boolean broken = brokenDay != null && brokenDay == i;
            Path path = outDir.resolve("orders_" + day + ".csv");
            Files.writeString(path, toCsv(generateDay(day, broken ? 0.45 : 0.03)), StandardCharsets.UTF_8);
            paths.add(path);
        }
        return paths;
    }

    List<Map<String, String>> generateDay(LocalDate day, double errorRate) {
        boolean weekend = day.getDayOfWeek() == DayOfWeek.SATURDAY || day.getDayOfWeek() == DayOfWeek.SUNDAY;
        int orders = poisson(weekend ? 380 : 300);
        List<String> cities = List.copyOf(CITY_WEIGHTS.keySet());
        double[] cityWeights = CITY_WEIGHTS.values().stream().mapToDouble(Integer::doubleValue).toArray();
        List<Map<String, String>> rows = new ArrayList<>();

        for (int n = 1; n <= orders; n++) {
            // About 2% of orders arrive late: placed just before midnight, exported the next day
            boolean late = random.nextDouble() < 0.02;
            LocalDate orderDay = late ? day.minusDays(1) : day;
            int hour = late ? 23 : weightedIndex(HOUR_WEIGHTS);
            LocalDateTime ts = orderDay.atTime(hour, random.nextInt(60), random.nextInt(60));

            Map<String, String> common = new LinkedHashMap<>();
            common.put("order_id", String.format("ORD-%s-%05d", day.toString().replace("-", ""), n));
            common.put("order_ts", ts.format(Schema.TIMESTAMP_FORMAT));
            common.put("customer_id", String.format("C%06d", 1 + random.nextInt(39_999)));
            String city = cities.get(weightedIndex(cityWeights));
            if (random.nextDouble() < 0.05) {   // exports from older stores have messy city names
                city = random.nextBoolean() ? city.toUpperCase(Locale.ROOT) : "  " + city.toLowerCase(Locale.ROOT) + " ";
            }
            common.put("city", city);
            common.put("currency", "TRY");
            common.put("payment_method", pick(new String[] {"card", "bank_transfer", "cash_on_delivery"}, 0.78, 0.12, 0.10));
            common.put("channel", pick(new String[] {"web", "mobile_app"}, 0.42, 0.58));
            common.put("status", pick(new String[] {"completed", "cancelled", "returned"}, 0.90, 0.06, 0.04));

            int lines = Integer.parseInt(pick(new String[] {"1", "2", "3"}, 0.7, 0.22, 0.08));
            List<Category> categories = new ArrayList<>(CATEGORIES);
            java.util.Collections.shuffle(categories, random);
            for (Category category : categories.subList(0, lines)) {
                Map<String, String> row = new LinkedHashMap<>(common);
                row.put("category", category.name());
                row.put("product_id", String.format("%s-%04d",
                        category.name().substring(0, 3).toUpperCase(Locale.ROOT), 1 + random.nextInt(category.products())));
                row.put("quantity", String.valueOf(new int[] {1, 1, 1, 1, 2, 2, 3, 5}[random.nextInt(8)]));
                row.put("unit_price", price(category.typicalPrice()));
                rows.add(row);
            }
        }
        for (Map<String, String> row : rows) {
            if (random.nextDouble() < errorRate) {
                ERRORS.get(random.nextInt(ERRORS.size())).accept(row, random);
            }
        }
        if (!rows.isEmpty() && random.nextDouble() < 0.5) {   // a duplicated export line
            rows.add(random.nextInt(rows.size()), new LinkedHashMap<>(rows.get(random.nextInt(rows.size()))));
        }
        return rows;
    }

    static String toCsv(List<Map<String, String>> rows) {
        StringBuilder out = new StringBuilder(String.join(",", Schema.REQUIRED_COLUMNS)).append('\n');
        for (Map<String, String> row : rows) {
            out.append(String.join(",", Schema.REQUIRED_COLUMNS.stream().map(row::get).toList())).append('\n');
        }
        return out.toString();
    }

    /** Shop-like prices: mostly ending in ,90 (for example 649.90), with a long tail of expensive items. */
    private String price(double typical) {
        double value = Math.max(9.9, Math.exp(Math.log(typical) + 0.5 * random.nextGaussian()));
        if (value > 50) {
            return String.format(Locale.ROOT, "%.2f", Math.round(value / 10) * 10 - 0.10);
        }
        return String.format(Locale.ROOT, "%.2f", value);
    }

    private int poisson(double lambda) {
        double limit = Math.exp(-lambda);
        double product = random.nextDouble();
        int count = 0;
        while (product > limit) {
            product *= random.nextDouble();
            count++;
        }
        return count;
    }

    private int weightedIndex(double[] weights) {
        double total = 0;
        for (double w : weights) {
            total += w;
        }
        double r = random.nextDouble() * total;
        for (int i = 0; i < weights.length; i++) {
            r -= weights[i];
            if (r < 0) {
                return i;
            }
        }
        return weights.length - 1;
    }

    private String pick(String[] values, double... weights) {
        return values[weightedIndex(weights)];
    }

    private static Map<String, Integer> linked(Object... pairs) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put((String) pairs[i], (Integer) pairs[i + 1]);
        }
        return map;
    }
}
