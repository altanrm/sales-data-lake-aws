package com.altanarmagan.datalake;

import static com.altanarmagan.datalake.TestData.csv;
import static com.altanarmagan.datalake.TestData.line;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.altanarmagan.datalake.storage.LocalStorage;

class PipelineTest {

    private static final String KEY = "orders_2026-12-01.csv";
    private static final LocalDate DEC_1 = LocalDate.of(2026, 12, 1);

    @TempDir
    Path tmp;
    private LocalStorage raw;
    private LocalStorage lake;

    @BeforeEach
    void setUp() {
        raw = new LocalStorage(tmp.resolve("raw"));
        lake = new LocalStorage(tmp.resolve("lake"));
    }

    private IngestionReport ingest(byte[] content) {
        raw.writeBytes(KEY, content);
        return Pipeline.ingestFile(raw, KEY, lake, 0.2);
    }

    /** 9 valid lines with distinct products, plus whatever is passed in. */
    private static byte[] export(String... extra) {
        String[] lines = new String[9 + extra.length];
        for (int i = 0; i < 9; i++) {
            lines[i] = line("order_id=ORD-" + i, "product_id=BOO-000" + i);
        }
        System.arraycopy(extra, 0, lines, 9, extra.length);
        return csv(lines);
    }

    @Test
    void cleanRowsBecomeAParquetPartitionPerOrderDate() {
        IngestionReport report = ingest(export(line("order_id=LATE", "order_ts=2026-11-30 23:58:00")));

        assertEquals(IngestionReport.SUCCEEDED, report.status);
        assertEquals(10, report.rowsRead);
        assertEquals(10, report.rowsValid);
        assertEquals(List.of("2026-11-30", "2026-12-01"), report.partitions);
        assertEquals("all rows valid", report.message);

        List<Map<String, Object>> dec1 = TestData.readParquet(lake.readBytes(Pipeline.curatedKey(DEC_1, "orders_2026-12-01")));
        assertEquals(9, dec1.size());
        Map<String, Object> row = dec1.get(0);
        assertEquals("İstanbul", row.get("city"));
        assertEquals(KEY, row.get("source_file"));
        assertEquals(2, row.get("quantity"));
        assertEquals(29980L, row.get("gross_amount"), "2 x 149.90 stored as cents of decimal(14,2)");
        assertEquals(1, TestData.readParquet(lake.readBytes(
                Pipeline.curatedKey(LocalDate.of(2026, 11, 30), "orders_2026-12-01"))).size());
    }

    @Test
    void invalidRowsGoToQuarantineWithLineNumberAndReason() {
        IngestionReport report = ingest(export(line("order_id=BAD", "currency=USD")));

        assertEquals(9, report.rowsValid);
        assertEquals(Map.of("invalid_currency", 1), report.rejectionReasons);
        assertEquals("1 invalid rows moved to quarantine", report.message);
        String quarantine = new String(lake.readBytes("quarantine/orders/orders_2026-12-01_rejected_rows.csv"), StandardCharsets.UTF_8);
        assertTrue(quarantine.startsWith("line_number,rejection_reason,order_id,"), quarantine);
        assertTrue(quarantine.contains("11,invalid_currency,BAD,"), quarantine);
    }

    @Test
    void reportIsWrittenAsSnakeCaseJson() {
        ingest(export());
        String json = new String(lake.readBytes(Pipeline.reportKey("orders_2026-12-01")), StandardCharsets.UTF_8);
        assertTrue(json.contains("\"source_key\" : \"orders_2026-12-01.csv\""), json);
        assertTrue(json.contains("\"rows_valid\" : 9"), json);
        assertTrue(json.contains("\"ingested_at\""), json);
    }

    @Test
    void aMostlyBrokenFileIsRejectedAsAWhole() {
        String[] broken = new String[5];
        for (int i = 0; i < 5; i++) {
            broken[i] = line("order_id=X" + i, "unit_price=N/A");
        }
        IngestionReport report = ingest(export(broken));

        assertEquals(IngestionReport.REJECTED_FILE, report.status);
        assertEquals("36% of rows are invalid (limit 20%); the export looks broken", report.message);
        assertTrue(report.partitions.isEmpty());
        assertTrue(lake.exists("quarantine/orders/orders_2026-12-01.csv"));
        assertTrue(lake.listKeys("curated/").isEmpty());
    }

    @Test
    void aBrokenReUploadLeavesTheGoodDataInPlace() {
        ingest(export());
        byte[] before = lake.readBytes(Pipeline.curatedKey(DEC_1, "orders_2026-12-01"));

        String[] broken = new String[5];
        for (int i = 0; i < 5; i++) {
            broken[i] = line("order_id=X" + i, "status=?");
        }
        IngestionReport report = ingest(export(broken));

        assertEquals(IngestionReport.REJECTED_FILE, report.status);
        assertArrayEquals(before, lake.readBytes(Pipeline.curatedKey(DEC_1, "orders_2026-12-01")));
    }

    @Test
    void runningTheSameFileTwiceGivesTheSameKeys() {
        ingest(export(line("order_id=BAD", "status=?")));
        List<String> first = lake.listKeys("");
        ingest(export(line("order_id=BAD", "status=?")));
        assertEquals(first, lake.listKeys(""));
    }

    @Test
    void aCorrectedReUploadRemovesPartitionsAndQuarantineItNoLongerHas() {
        ingest(export(line("order_id=LATE", "order_ts=2026-11-30 23:58:00"), line("order_id=BAD", "status=?")));
        assertTrue(lake.exists(Pipeline.curatedKey(LocalDate.of(2026, 11, 30), "orders_2026-12-01")));
        assertTrue(lake.exists("quarantine/orders/orders_2026-12-01_rejected_rows.csv"));

        IngestionReport report = ingest(export());

        assertEquals(List.of("2026-12-01"), report.partitions);
        assertFalse(lake.exists(Pipeline.curatedKey(LocalDate.of(2026, 11, 30), "orders_2026-12-01")));
        assertFalse(lake.exists("quarantine/orders/orders_2026-12-01_rejected_rows.csv"));
    }

    @Test
    void aFileWithoutRequiredColumnsIsRejected() {
        IngestionReport report = ingest("order_id,order_ts\nORD-1,2026-12-01 10:00:00\n".getBytes(StandardCharsets.UTF_8));
        assertEquals(IngestionReport.REJECTED_FILE, report.status);
        assertTrue(report.message.startsWith("missing columns: customer_id, city"), report.message);
    }

    @Test
    void aFileWithOnlyAHeaderIsRejected() {
        IngestionReport report = ingest((TestData.HEADER + "\n").getBytes(StandardCharsets.UTF_8));
        assertEquals("file has no data rows", report.message);
    }

    @Test
    void aFileThatIsNotUtf8IsRejected() {
        byte[] latin1 = (TestData.HEADER + "\n" + line("city=Düzce") + "\n").getBytes(StandardCharsets.ISO_8859_1);
        IngestionReport report = ingest(latin1);
        assertEquals(IngestionReport.REJECTED_FILE, report.status);
        assertTrue(report.message.contains("not valid UTF-8"), report.message);
    }

    @Test
    void anExcelByteOrderMarkIsIgnored() {
        byte[] content = export();
        byte[] withBom = new byte[content.length + 3];
        withBom[0] = (byte) 0xEF;
        withBom[1] = (byte) 0xBB;
        withBom[2] = (byte) 0xBF;
        System.arraycopy(content, 0, withBom, 3, content.length);
        assertEquals(IngestionReport.SUCCEEDED, ingest(withBom).status);
    }

    @Test
    void reasonsAreCountedMostFrequentFirst() {
        IngestionReport report = ingest(export(
                line("order_id=A", "status=?"), line("order_id=B", "currency=EUR"), line("order_id=C", "currency=USD")));
        assertEquals(List.of("invalid_currency", "invalid_status"), List.copyOf(report.rejectionReasons.keySet()));
        assertEquals(2, report.rejectionReasons.get("invalid_currency"));
    }

    @Test
    void moneyKeepsExactDecimals() {
        ingest(csv(line("unit_price=0.10", "quantity=3")));
        Map<String, Object> row = TestData.readParquet(lake.readBytes(Pipeline.curatedKey(DEC_1, "orders_2026-12-01"))).get(0);
        assertEquals(new BigDecimal("0.30"), BigDecimal.valueOf((Long) row.get("gross_amount"), 2));
    }
}
