package com.altanarmagan.datalake;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.altanarmagan.datalake.storage.S3Storage;
import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.S3Event;
import com.amazonaws.services.lambda.runtime.events.models.s3.S3EventNotification.S3EventNotificationRecord;

import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.services.s3.S3Client;

/** AWS Lambda entry point: S3 sends an event for every new export in the raw bucket. */
public class Handler implements RequestHandler<S3Event, Map<String, Object>> {

    private final S3Client s3;
    private final String lakeBucket;
    private final double maxRejectRate;

    /** Used by Lambda. The client is created once per container and reused across invocations. */
    public Handler() {
        this(S3Client.builder().httpClient(UrlConnectionHttpClient.create()).build(),
                System.getenv("LAKE_BUCKET"),
                Double.parseDouble(System.getenv().getOrDefault("MAX_REJECT_RATE",
                        String.valueOf(Pipeline.DEFAULT_MAX_REJECT_RATE))));
    }

    public Handler(S3Client s3, String lakeBucket, double maxRejectRate) {
        if (lakeBucket == null || lakeBucket.isBlank()) {
            throw new IllegalStateException("LAKE_BUCKET is not set");
        }
        this.s3 = s3;
        this.lakeBucket = lakeBucket;
        this.maxRejectRate = maxRejectRate;
    }

    @Override
    public Map<String, Object> handleRequest(S3Event event, Context context) {
        S3Storage lake = new S3Storage(s3, lakeBucket);
        List<IngestionReport> reports = new ArrayList<>();
        for (S3EventNotificationRecord record : event.getRecords()) {
            String bucket = record.getS3().getBucket().getName();
            // S3 URL-encodes keys in events: "orders/my file.csv" arrives as "orders/my+file.csv"
            String key = URLDecoder.decode(record.getS3().getObject().getKey(), StandardCharsets.UTF_8);
            IngestionReport report = Pipeline.ingestFile(new S3Storage(s3, bucket), key, lake, maxRejectRate);
            // One JSON line per file, easy to search in CloudWatch Logs Insights
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("event", "file_ingested");
            line.putAll(Json.mapper().convertValue(report, Map.class));
            String json = Json.compact(line);
            if (context != null && context.getLogger() != null) {
                context.getLogger().log(json);
            } else {
                System.out.println(json);
            }
            reports.add(report);
        }
        return Map.of("files", reports.stream().map(r -> Json.mapper().convertValue(r, Map.class)).toList());
    }
}
