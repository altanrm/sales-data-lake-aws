package com.altanarmagan.datalake;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;

/** What happened to one export file. Written next to the data as JSON and logged by the Lambda function. */
@JsonPropertyOrder({"source_key", "status", "rows_read", "rows_valid", "rows_rejected", "rejection_reasons",
        "partitions", "message", "ingested_at", "duration_ms"})
public class IngestionReport {

    public static final String SUCCEEDED = "SUCCEEDED";
    public static final String REJECTED_FILE = "REJECTED_FILE";

    public String sourceKey;
    public String status = SUCCEEDED;
    public int rowsRead;
    public int rowsValid;
    public int rowsRejected;
    public Map<String, Integer> rejectionReasons = new LinkedHashMap<>();
    public List<String> partitions = new ArrayList<>();
    public String message = "";
    public String ingestedAt = "";
    public long durationMs;

    public IngestionReport() {
    }

    public IngestionReport(String sourceKey, String ingestedAt) {
        this.sourceKey = sourceKey;
        this.ingestedAt = ingestedAt;
    }

    public boolean succeeded() {
        return SUCCEEDED.equals(status);
    }
}
