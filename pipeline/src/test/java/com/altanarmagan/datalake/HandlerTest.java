package com.altanarmagan.datalake;

import static com.altanarmagan.datalake.TestData.csv;
import static com.altanarmagan.datalake.TestData.line;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.altanarmagan.datalake.storage.S3Storage;
import com.amazonaws.services.lambda.runtime.events.S3Event;
import com.amazonaws.services.lambda.runtime.events.models.s3.S3EventNotification;

class HandlerTest {

    private static S3Event event(String bucket, String encodedKey) {
        var object = new S3EventNotification.S3ObjectEntity(encodedKey, 100L, "etag", "1", "seq");
        var bucketEntity = new S3EventNotification.S3BucketEntity(bucket, null, "arn:aws:s3:::" + bucket);
        var s3 = new S3EventNotification.S3Entity("config", bucketEntity, object, "1.0");
        var record = new S3EventNotification.S3EventNotificationRecord("eu-central-1", "ObjectCreated:Put",
                "aws:s3", "2026-12-01T00:00:00.000Z", "2.1", null, null, s3, null);
        return new S3Event(List.of(record));
    }

    @Test
    @SuppressWarnings("unchecked")
    void anS3EventIsIngestedIntoTheLakeBucket() {
        FakeS3Client s3 = new FakeS3Client();
        s3.put("raw-bucket", "orders/orders_2026-12-01.csv", csv(line(), line("order_id=ORD-2")));

        Map<String, Object> result = new Handler(s3, "lake-bucket", 0.2)
                .handleRequest(event("raw-bucket", "orders/orders_2026-12-01.csv"), null);

        List<Map<String, Object>> files = (List<Map<String, Object>>) result.get("files");
        assertEquals("SUCCEEDED", files.get(0).get("status"));
        assertEquals(2, files.get(0).get("rows_valid"));
        assertNotNull(s3.get("lake-bucket", "curated/orders/dt=2026-12-01/orders_2026-12-01.parquet"));
        assertNotNull(s3.get("lake-bucket", "reports/orders/orders_2026-12-01.json"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void urlEncodedKeysAreDecoded() {
        FakeS3Client s3 = new FakeS3Client();
        s3.put("raw-bucket", "orders/store 7 export.csv", csv(line()));

        Map<String, Object> result = new Handler(s3, "lake-bucket", 0.2)
                .handleRequest(event("raw-bucket", "orders/store+7+export.csv"), null);

        assertEquals("orders/store 7 export.csv", ((List<Map<String, Object>>) result.get("files")).get(0).get("source_key"));
        assertNotNull(s3.get("lake-bucket", "curated/orders/dt=2026-12-01/store 7 export.parquet"));
    }

    @Test
    void s3StorageListsAndDeletesKeys() {
        FakeS3Client s3 = new FakeS3Client();
        S3Storage storage = new S3Storage(s3, "b");
        storage.writeBytes("a/1.txt", new byte[] {1});
        storage.writeBytes("a/2.txt", new byte[] {2});
        storage.writeBytes("b/3.txt", new byte[] {3});
        assertEquals(List.of("a/1.txt", "a/2.txt"), storage.listKeys("a/"));
        storage.delete("a/1.txt");
        assertEquals(false, storage.exists("a/1.txt"));
        assertEquals(true, storage.exists("a/2.txt"));
    }

    @Test
    void theLakeBucketMustBeConfigured() {
        assertThrows(IllegalStateException.class, () -> new Handler(new FakeS3Client(), " ", 0.2));
    }
}
