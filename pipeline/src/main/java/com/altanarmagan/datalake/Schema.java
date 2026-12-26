package com.altanarmagan.datalake;

import java.text.Normalizer;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

/** The data contract for order exports: expected columns, allowed values and the Parquet / Glue schema. */
public final class Schema {

    public static final String DATASET = "orders";

    /** Local time (Europe/Istanbul), exactly as the shop system exports it. */
    public static final DateTimeFormatter TIMESTAMP_FORMAT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss").withResolverStyle(ResolverStyle.STRICT);

    public static final List<String> REQUIRED_COLUMNS = List.of(
            "order_id", "order_ts", "customer_id", "city", "category", "product_id",
            "quantity", "unit_price", "currency", "payment_method", "channel", "status");

    /** Checked in this order; the first column with an unknown value gives the rejection reason. */
    public static final Map<String, Set<String>> ALLOWED_VALUES = orderedMap(
            "currency", Set.of("TRY"),
            "category", Set.of("Electronics", "Home", "Fashion", "Books", "Beauty", "Sports", "Grocery"),
            "payment_method", Set.of("card", "bank_transfer", "cash_on_delivery"),
            "channel", Set.of("web", "mobile_app"),
            "status", Set.of("completed", "cancelled", "returned"));

    public static final int MAX_QUANTITY = 1_000;
    public static final int MAX_UNIT_PRICE = 1_000_000;

    public static final List<String> CITIES = List.of(
            "İstanbul", "Ankara", "İzmir", "Bursa", "Antalya", "Kocaeli", "Adana", "Konya",
            "Gaziantep", "Eskişehir", "Mersin", "Kayseri", "Samsun", "Trabzon");

    private static final Map<String, String> CANONICAL_CITY =
            CITIES.stream().collect(Collectors.toMap(Schema::cityKey, Function.identity()));

    /**
     * Columns of the curated Parquet files with their Glue / Athena types. The CDK app builds the Glue
     * table from this list; the partition column "dt" is part of the S3 path, not of the files.
     */
    public static final Map<String, String> GLUE_COLUMNS = orderedMap(
            "order_id", "string",
            "order_ts", "timestamp",
            "customer_id", "string",
            "city", "string",
            "category", "string",
            "product_id", "string",
            "quantity", "int",
            "unit_price", "decimal(12,2)",
            "gross_amount", "decimal(14,2)",
            "currency", "string",
            "payment_method", "string",
            "channel", "string",
            "status", "string",
            "source_file", "string",
            "ingested_at", "timestamp");

    /** Must describe the same columns as GLUE_COLUMNS (a test checks this). */
    public static final MessageType PARQUET_SCHEMA = Types.buildMessage()
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("order_id")
            .required(INT64).as(timestampMillis()).named("order_ts")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("customer_id")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("city")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("category")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("product_id")
            .required(INT32).named("quantity")
            .required(INT64).as(LogicalTypeAnnotation.decimalType(2, 12)).named("unit_price")
            .required(INT64).as(LogicalTypeAnnotation.decimalType(2, 14)).named("gross_amount")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("currency")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("payment_method")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("channel")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("status")
            .required(BINARY).as(LogicalTypeAnnotation.stringType()).named("source_file")
            .required(INT64).as(timestampMillis()).named("ingested_at")
            .named(DATASET);

    private Schema() {
    }

    /** "  istanbul ", "ISTANBUL" and "İstanbul" all map to the same key: "istanbul". */
    public static String cityKey(String name) {
        // NFKD splits letters like 'ş' or 'İ' into a base letter plus a mark; removing the marks leaves
        // plain ASCII. The dotless 'ı' has no such split, so it is replaced by hand.
        String decomposed = Normalizer.normalize(name.replace('ı', 'i'), Normalizer.Form.NFKD);
        String plain = decomposed.replaceAll("\\p{M}", "");
        return String.join(" ", plain.toLowerCase(Locale.ROOT).trim().split("\\s+"));
    }

    /** Known cities get their official spelling; anything else is only trimmed. */
    public static String normalizeCity(String name) {
        String trimmed = String.join(" ", name.trim().split("\\s+"));
        return CANONICAL_CITY.getOrDefault(cityKey(trimmed), trimmed);
    }

    private static LogicalTypeAnnotation timestampMillis() {
        return LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS);
    }

    @SuppressWarnings("unchecked")
    private static <V> Map<String, V> orderedMap(Object... keysAndValues) {
        Map<String, V> map = new LinkedHashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put((String) keysAndValues[i], (V) keysAndValues[i + 1]);
        }
        return java.util.Collections.unmodifiableMap(map);
    }
}
