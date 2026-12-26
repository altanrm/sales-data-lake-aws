package com.altanarmagan.datalake;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Row-level data quality checks. Every invalid row gets exactly one reason: the first rule it breaks. */
public final class Validation {

    /** A row that passed every rule, typed and cleaned for the curated zone. */
    public record ValidRow(
            String orderId, LocalDateTime orderTs, String customerId, String city, String category,
            String productId, int quantity, BigDecimal unitPrice, BigDecimal grossAmount,
            String currency, String paymentMethod, String channel, String status) {
    }

    /** A row that broke a rule: its line in the file (the header is line 1), the reason and the original values. */
    public record RejectedRow(long lineNumber, String reason, List<String> originalValues) {
    }

    /** One data row of an export as read from the CSV, before any checks. */
    public record RawRow(long lineNumber, Map<String, String> values, List<String> originalValues) {
    }

    public record Result(List<ValidRow> valid, List<RejectedRow> rejected) {
    }

    private Validation() {
    }

    public static List<String> missingColumns(List<String> header) {
        return Schema.REQUIRED_COLUMNS.stream().filter(c -> !header.contains(c)).toList();
    }

    public static Result validate(List<RawRow> rows) {
        List<ValidRow> valid = new ArrayList<>();
        List<RejectedRow> rejected = new ArrayList<>();
        Set<String> seenOrderLines = new HashSet<>();

        for (RawRow row : rows) {
            Map<String, String> v = row.values();
            Optional<String> reason = firstBrokenRule(v);
            if (reason.isEmpty()) {
                // The same product twice in one order is an export error; the first occurrence is kept
                String orderLine = v.get("order_id").strip() + "\u0000" + v.get("product_id").strip();
                if (!seenOrderLines.add(orderLine)) {
                    reason = Optional.of("duplicate_line");
                }
            }
            if (reason.isPresent()) {
                rejected.add(new RejectedRow(row.lineNumber(), reason.get(), row.originalValues()));
            } else {
                valid.add(toValidRow(v));
            }
        }
        return new Result(valid, rejected);
    }

    static Optional<String> firstBrokenRule(Map<String, String> v) {
        for (String column : Schema.REQUIRED_COLUMNS) {
            if (value(v, column).isEmpty()) {
                return Optional.of("missing_value:" + column);
            }
        }
        if (parseTimestamp(value(v, "order_ts")).isEmpty()) {
            return Optional.of("invalid_timestamp");
        }
        if (parseQuantity(value(v, "quantity")).isEmpty()) {
            return Optional.of("invalid_quantity");
        }
        if (parsePrice(value(v, "unit_price")).isEmpty()) {
            return Optional.of("invalid_price");
        }
        for (Map.Entry<String, Set<String>> allowed : Schema.ALLOWED_VALUES.entrySet()) {
            if (!allowed.getValue().contains(value(v, allowed.getKey()))) {
                return Optional.of("invalid_" + allowed.getKey());
            }
        }
        return Optional.empty();
    }

    static Optional<LocalDateTime> parseTimestamp(String text) {
        try {
            return Optional.of(LocalDateTime.parse(text, Schema.TIMESTAMP_FORMAT));
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
    }

    /** A whole number from 1 to MAX_QUANTITY; "2" and "2.0" are fine, "1.5" and "-2" are not. */
    static Optional<Integer> parseQuantity(String text) {
        Optional<BigDecimal> number = parseNumber(text);
        if (number.isEmpty()) {
            return Optional.empty();
        }
        BigDecimal q = number.get().stripTrailingZeros();
        if (q.scale() > 0 || q.compareTo(BigDecimal.ONE) < 0 || q.compareTo(BigDecimal.valueOf(Schema.MAX_QUANTITY)) > 0) {
            return Optional.empty();
        }
        return Optional.of(q.intValueExact());
    }

    /** Positive, at most MAX_UNIT_PRICE and at most two decimals (prices are in kuruş, not fractions of it). */
    static Optional<BigDecimal> parsePrice(String text) {
        Optional<BigDecimal> number = parseNumber(text);
        if (number.isEmpty()) {
            return Optional.empty();
        }
        BigDecimal p = number.get();
        if (p.signum() <= 0 || p.compareTo(BigDecimal.valueOf(Schema.MAX_UNIT_PRICE)) > 0
                || p.stripTrailingZeros().scale() > 2) {
            return Optional.empty();
        }
        return Optional.of(p.setScale(2, RoundingMode.UNNECESSARY));
    }

    private static Optional<BigDecimal> parseNumber(String text) {
        try {
            return Optional.of(new BigDecimal(text));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private static String value(Map<String, String> v, String column) {
        String raw = v.get(column);
        return raw == null ? "" : raw.strip();
    }

    private static ValidRow toValidRow(Map<String, String> v) {
        int quantity = parseQuantity(value(v, "quantity")).orElseThrow();
        BigDecimal unitPrice = parsePrice(value(v, "unit_price")).orElseThrow();
        return new ValidRow(
                value(v, "order_id"),
                parseTimestamp(value(v, "order_ts")).orElseThrow(),
                value(v, "customer_id"),
                Schema.normalizeCity(value(v, "city")),
                value(v, "category"),
                value(v, "product_id"),
                quantity,
                unitPrice,
                unitPrice.multiply(BigDecimal.valueOf(quantity)),
                value(v, "currency"),
                value(v, "payment_method"),
                value(v, "channel"),
                value(v, "status"));
    }
}
