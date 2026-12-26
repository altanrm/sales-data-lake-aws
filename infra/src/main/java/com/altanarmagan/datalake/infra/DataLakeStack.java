package com.altanarmagan.datalake.infra;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.altanarmagan.datalake.Schema;

import software.amazon.awscdk.CfnOutput;
import software.amazon.awscdk.Duration;
import software.amazon.awscdk.RemovalPolicy;
import software.amazon.awscdk.Stack;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.services.athena.CfnNamedQuery;
import software.amazon.awscdk.services.athena.CfnWorkGroup;
import software.amazon.awscdk.services.glue.CfnDatabase;
import software.amazon.awscdk.services.glue.CfnTable;
import software.amazon.awscdk.services.lambda.Code;
import software.amazon.awscdk.services.lambda.Function;
import software.amazon.awscdk.services.lambda.Runtime;
import software.amazon.awscdk.services.logs.LogGroup;
import software.amazon.awscdk.services.logs.RetentionDays;
import software.amazon.awscdk.services.s3.BlockPublicAccess;
import software.amazon.awscdk.services.s3.Bucket;
import software.amazon.awscdk.services.s3.BucketEncryption;
import software.amazon.awscdk.services.s3.EventType;
import software.amazon.awscdk.services.s3.LifecycleRule;
import software.amazon.awscdk.services.s3.NotificationKeyFilter;
import software.amazon.awscdk.services.s3.StorageClass;
import software.amazon.awscdk.services.s3.Transition;
import software.amazon.awscdk.services.s3.notifications.LambdaDestination;
import software.amazon.awscdk.services.sqs.Queue;
import software.constructs.Construct;

/** All AWS resources of the data lake, defined as code. */
public class DataLakeStack extends Stack {

    public static final String DATABASE = "sales_lake";
    public static final String WORKGROUP = "sales-lake";

    /** Paths are relative to the infra folder, where `cdk synth` and the tests run. */
    public static final Path LAMBDA_JAR = Path.of("../pipeline/target/pipeline-1.0.0-lambda.jar");
    public static final Path QUERIES_DIR = Path.of("../queries");

    public DataLakeStack(Construct scope, String id, StackProps props, String maxRejectRate) {
        super(scope, id, props);

        // --- Storage: three private, encrypted buckets ------------------------------------------------
        // Demo setting: the buckets and their data are deleted with the stack. Production would RETAIN them.
        Bucket raw = Bucket.Builder.create(this, "RawBucket")
                .blockPublicAccess(BlockPublicAccess.BLOCK_ALL)
                .encryption(BucketEncryption.S3_MANAGED)
                .enforceSsl(true)
                .versioned(true)
                .removalPolicy(RemovalPolicy.DESTROY)
                .autoDeleteObjects(true)
                .lifecycleRules(List.of(LifecycleRule.builder()
                        .id("archive-raw-exports")
                        .transitions(List.of(Transition.builder()
                                .storageClass(StorageClass.GLACIER_INSTANT_RETRIEVAL)
                                .transitionAfter(Duration.days(30))
                                .build()))
                        .expiration(Duration.days(365))
                        .noncurrentVersionExpiration(Duration.days(30))
                        .build()))
                .build();

        Bucket lake = Bucket.Builder.create(this, "LakeBucket")
                .blockPublicAccess(BlockPublicAccess.BLOCK_ALL)
                .encryption(BucketEncryption.S3_MANAGED)
                .enforceSsl(true)
                .removalPolicy(RemovalPolicy.DESTROY)
                .autoDeleteObjects(true)
                .lifecycleRules(List.of(LifecycleRule.builder()
                        .id("expire-quarantine")
                        .prefix("quarantine/")
                        .expiration(Duration.days(90))
                        .build()))
                .build();

        Bucket athenaResults = Bucket.Builder.create(this, "AthenaResultsBucket")
                .blockPublicAccess(BlockPublicAccess.BLOCK_ALL)
                .encryption(BucketEncryption.S3_MANAGED)
                .enforceSsl(true)
                .removalPolicy(RemovalPolicy.DESTROY)
                .autoDeleteObjects(true)
                .lifecycleRules(List.of(LifecycleRule.builder()
                        .id("expire-query-results")
                        .expiration(Duration.days(7))
                        .build()))
                .build();

        // --- Processing: one Lambda run per uploaded export -------------------------------------------
        Queue deadLetters = Queue.Builder.create(this, "IngestDeadLetterQueue")
                .retentionPeriod(Duration.days(14))
                .enforceSsl(true)
                .build();
        LogGroup logGroup = LogGroup.Builder.create(this, "IngestLogs")
                .retention(RetentionDays.TWO_WEEKS)
                .removalPolicy(RemovalPolicy.DESTROY)
                .build();

        Function ingest = Function.Builder.create(this, "IngestFunction")
                .runtime(Runtime.JAVA_21)
                .handler("com.altanarmagan.datalake.Handler::handleRequest")
                .code(Code.fromAsset(LAMBDA_JAR.toString()))
                .memorySize(1024)
                .timeout(Duration.minutes(2))
                .environment(Map.of(
                        "LAKE_BUCKET", lake.getBucketName(),
                        "MAX_REJECT_RATE", maxRejectRate))
                .retryAttempts(2)                // S3 invokes asynchronously; a failed event is retried twice
                .deadLetterQueue(deadLetters)    // and then kept here instead of being lost
                .logGroup(logGroup)
                .description("Validates order exports and writes them to the lake as partitioned Parquet")
                .build();

        raw.grantRead(ingest);                   // least privilege: read raw, read/write/delete in the lake
        lake.grantReadWrite(ingest);
        lake.grantDelete(ingest);
        raw.addEventNotification(EventType.OBJECT_CREATED, new LambdaDestination(ingest),
                NotificationKeyFilter.builder().prefix(Schema.DATASET + "/").suffix(".csv").build());

        // --- Catalog: a Glue table over the curated Parquet files -------------------------------------
        CfnDatabase database = CfnDatabase.Builder.create(this, "Database")
                .catalogId(getAccount())
                .databaseInput(CfnDatabase.DatabaseInputProperty.builder()
                        .name(DATABASE)
                        .description("Curated sales data from the online shop")
                        .build())
                .build();

        String curatedLocation = "s3://" + lake.getBucketName() + "/curated/" + Schema.DATASET + "/";
        CfnTable table = CfnTable.Builder.create(this, "OrdersTable")
                .catalogId(getAccount())
                .databaseName(DATABASE)
                .tableInput(CfnTable.TableInputProperty.builder()
                        .name(Schema.DATASET)
                        .tableType("EXTERNAL_TABLE")
                        .description("One row per order line. Partitioned by order date (dt).")
                        .parameters(Map.of(
                                "classification", "parquet",
                                // Partition projection: Athena works out the partition paths from the date range,
                                // so no crawler or MSCK REPAIR is needed after each upload
                                "projection.enabled", "true",
                                "projection.dt.type", "date",
                                "projection.dt.format", "yyyy-MM-dd",
                                "projection.dt.range", "2024-01-01,NOW",
                                "projection.dt.interval", "1",
                                "projection.dt.interval.unit", "DAYS",
                                "storage.location.template", curatedLocation + "dt=${dt}/"))
                        .partitionKeys(List.of(CfnTable.ColumnProperty.builder().name("dt").type("string").build()))
                        .storageDescriptor(CfnTable.StorageDescriptorProperty.builder()
                                .location(curatedLocation)
                                .inputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
                                .outputFormat("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat")
                                .serdeInfo(CfnTable.SerdeInfoProperty.builder()
                                        .serializationLibrary("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe")
                                        .build())
                                .columns(Schema.GLUE_COLUMNS.entrySet().stream()
                                        .map(c -> (Object) CfnTable.ColumnProperty.builder().name(c.getKey()).type(c.getValue()).build())
                                        .toList())
                                .build())
                        .build())
                .build();
        table.addDependency(database);

        // --- Queries: an Athena workgroup with a cost limit, plus the saved reports -------------------
        CfnWorkGroup workgroup = CfnWorkGroup.Builder.create(this, "WorkGroup")
                .name(WORKGROUP)
                .state("ENABLED")
                .recursiveDeleteOption(true)
                .workGroupConfiguration(CfnWorkGroup.WorkGroupConfigurationProperty.builder()
                        .enforceWorkGroupConfiguration(true)
                        .publishCloudWatchMetricsEnabled(true)
                        .bytesScannedCutoffPerQuery(1_000_000_000)   // a runaway query stops at 1 GB scanned
                        .resultConfiguration(CfnWorkGroup.ResultConfigurationProperty.builder()
                                .outputLocation("s3://" + athenaResults.getBucketName() + "/")
                                .encryptionConfiguration(CfnWorkGroup.EncryptionConfigurationProperty.builder()
                                        .encryptionOption("SSE_S3")
                                        .build())
                                .build())
                        .build())
                .build();

        for (Path file : queryFiles()) {
            String name = file.getFileName().toString().replace(".sql", "");
            String sql = read(file);
            CfnNamedQuery query = CfnNamedQuery.Builder.create(this, "Query" + toPascalCase(name))
                    .name(name)
                    .database(DATABASE)
                    .workGroup(WORKGROUP)
                    .queryString(sql)
                    .description(sql.lines().findFirst().orElse(name).replaceFirst("^--\\s*", ""))
                    .build();
            query.addDependency(workgroup);
            query.addDependency(database);
        }

        CfnOutput.Builder.create(this, "RawBucketName").value(raw.getBucketName()).build();
        CfnOutput.Builder.create(this, "LakeBucketName").value(lake.getBucketName()).build();
        CfnOutput.Builder.create(this, "AthenaWorkGroup").value(WORKGROUP).build();
        CfnOutput.Builder.create(this, "UploadExample")
                .value("aws s3 cp data/raw/orders_2026-12-01.csv s3://" + raw.getBucketName() + "/" + Schema.DATASET + "/")
                .build();
        CfnOutput.Builder.create(this, "DeadLetterQueueUrl").value(deadLetters.getQueueUrl()).build();
    }

    public static List<Path> queryFiles() {
        try (Stream<Path> files = Files.list(QUERIES_DIR)) {
            return files.filter(p -> p.toString().endsWith(".sql")).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String read(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String toPascalCase(String name) {
        StringBuilder out = new StringBuilder();
        for (String part : name.split("_")) {
            if (!part.isEmpty()) {
                out.append(Character.toUpperCase(part.charAt(0))).append(part.substring(1));
            }
        }
        return out.toString();
    }
}
