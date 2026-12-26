package com.altanarmagan.datalake;

import static com.altanarmagan.datalake.TestData.line;
import static com.altanarmagan.datalake.TestData.rows;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

class ValidationTest {

    private static String reasonFor(String... overrides) {
        Validation.Result result = Validation.validate(rows(line(overrides)));
        assertEquals(1, result.rejected().size(), "expected the row to be rejected");
        return result.rejected().get(0).reason();
    }

    @Test
    void aCorrectRowIsTypedAndCleaned() {
        Validation.Result result = Validation.validate(rows(line("city=  istanbul ", "quantity=3", "unit_price=19.9")));
        assertTrue(result.rejected().isEmpty());
        Validation.ValidRow row = result.valid().get(0);
        assertEquals("İstanbul", row.city());
        assertEquals(LocalDateTime.of(2026, 12, 1, 10, 15), row.orderTs());
        assertEquals(3, row.quantity());
        assertEquals(new BigDecimal("19.90"), row.unitPrice());
        assertEquals(new BigDecimal("59.70"), row.grossAmount());
    }

    @ParameterizedTest(name = "{0}={1} -> {2}")
    @CsvSource({
            "customer_id, '', missing_value:customer_id",
            "order_ts, 2026-12-01 25:61:00, invalid_timestamp",
            "order_ts, 2026-02-30 10:00:00, invalid_timestamp",
            "order_ts, 01.12.2026 10:00, invalid_timestamp",
            "quantity, -2, invalid_quantity",
            "quantity, 1.5, invalid_quantity",
            "quantity, 0, invalid_quantity",
            "quantity, 1001, invalid_quantity",
            "quantity, two, invalid_quantity",
            "unit_price, N/A, invalid_price",
            "unit_price, 10.999, invalid_price",
            "unit_price, 0, invalid_price",
            "unit_price, -5, invalid_price",
            "unit_price, 1000000.01, invalid_price",
            "currency, USD, invalid_currency",
            "category, Toys, invalid_category",
            "payment_method, crypto, invalid_payment_method",
            "channel, store, invalid_channel",
            "status, shipped?, invalid_status",
    })
    void eachRuleRejectsWithItsOwnReason(String column, String value, String reason) {
        assertEquals(reason, reasonFor(column + "=" + (value == null ? "" : value)));
    }

    @Test
    void wholeNumbersWrittenWithDecimalsAreAccepted() {
        Validation.Result result = Validation.validate(rows(line("quantity=2.0", "unit_price=100")));
        assertTrue(result.rejected().isEmpty());
        assertEquals(2, result.valid().get(0).quantity());
        assertEquals(new BigDecimal("100.00"), result.valid().get(0).unitPrice());
    }

    @Test
    void theFirstBrokenRuleWins() {
        assertEquals("missing_value:customer_id", reasonFor("customer_id=", "currency=USD", "quantity=-1"));
        assertEquals("invalid_quantity", reasonFor("quantity=-1", "currency=USD"));
    }

    @Test
    void theSameProductTwiceInOneOrderKeepsTheFirstLine() {
        Validation.Result result = Validation.validate(rows(
                line("quantity=1"), line("quantity=5"), line("product_id=BOO-0002")));
        assertEquals(2, result.valid().size());
        assertEquals(1, result.valid().get(0).quantity());
        assertEquals("duplicate_line", result.rejected().get(0).reason());
        assertEquals(3, result.rejected().get(0).lineNumber());
    }

    @Test
    void anInvalidFirstLineDoesNotMakeTheSecondADuplicate() {
        Validation.Result result = Validation.validate(rows(line("status=?"), line()));
        assertEquals(1, result.valid().size());
        assertEquals(List.of("invalid_status"), result.rejected().stream().map(Validation.RejectedRow::reason).toList());
    }

    @Test
    void rejectedRowsKeepTheirLineNumberAndOriginalValues() {
        Validation.RejectedRow row = Validation.validate(rows(line(), line("product_id=X", "unit_price=N/A")))
                .rejected().get(0);
        assertEquals(3, row.lineNumber());
        assertEquals("N/A", row.originalValues().get(Schema.REQUIRED_COLUMNS.indexOf("unit_price")));
    }

    @Test
    void missingColumnsAreListedInContractOrder() {
        assertEquals(List.of("city", "status"), Validation.missingColumns(
                Schema.REQUIRED_COLUMNS.stream().filter(c -> !c.equals("city") && !c.equals("status")).toList()));
    }
}
