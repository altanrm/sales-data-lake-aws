package com.altanarmagan.datalake.infra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.altanarmagan.datalake.Schema;

import software.amazon.awscdk.App;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.assertions.Match;
import software.amazon.awscdk.assertions.Template;

/** Checks the AWS resources the CDK app defines, without deploying anything. */
class DataLakeStackTest {

    private static Template template;

    @BeforeAll
    static void synthesize() {
        // The CDK runs on Node.js and needs the Lambda jar built by the pipeline module
        assumeTrue(nodeIsInstalled(), "Node.js is not installed, skipping the infrastructure tests");
        assumeTrue(Files.exists(DataLakeStack.LAMBDA_JAR), "run `mvn package` first to build the Lambda jar");
        App app = new App();
        template = Template.fromStack(new DataLakeStack(app, "SalesDataLake", StackProps.builder().build(), "0.2"));
    }

    private static boolean nodeIsInstalled() {
        try {
            return new ProcessBuilder("node", "--version").start().waitFor() == 0;
        } catch (Exception e) {
            return false;
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void everyBucketIsPrivateAndEncrypted() {
        Map<String, Map<String, Object>> buckets = template.findResources("AWS::S3::Bucket");
        assertEquals(3, buckets.size());
        for (Map<String, Object> bucket : buckets.values()) {
            Map<String, Object> props = (Map<String, Object>) bucket.get("Properties");
            assertEquals(Map.of("BlockPublicAcls", true, "BlockPublicPolicy", true, "IgnorePublicAcls", true,
                    "RestrictPublicBuckets", true), props.get("PublicAccessBlockConfiguration"));
            String algorithm = ((Map<String, Object>) ((Map<String, Object>) ((List<Object>) ((Map<String, Object>)
                    props.get("BucketEncryption")).get("ServerSideEncryptionConfiguration")).get(0))
                    .get("ServerSideEncryptionByDefault")).get("SSEAlgorithm").toString();
            assertEquals("AES256", algorithm);
        }
    }

    @Test
    void ingestFunctionRunsThePipelineJarOnJava21() {
        template.hasResourceProperties("AWS::Lambda::Function", Map.of(
                "Runtime", "java21",
                "Handler", "com.altanarmagan.datalake.Handler::handleRequest",
                "Environment", Map.of("Variables", Map.of("MAX_REJECT_RATE", "0.2", "LAKE_BUCKET", Match.anyValue())),
                "DeadLetterConfig", Match.objectLike(Map.of("TargetArn", Match.anyValue()))));
        template.hasResourceProperties("AWS::Lambda::EventInvokeConfig", Map.of("MaximumRetryAttempts", 2));
    }

    @Test
    void onlyCsvFilesUnderOrdersTriggerTheFunction() {
        template.hasResourceProperties("Custom::S3BucketNotifications", Map.of(
                "NotificationConfiguration", Map.of("LambdaFunctionConfigurations", List.of(Match.objectLike(Map.of(
                        "Events", List.of("s3:ObjectCreated:*"),
                        "Filter", Map.of("Key", Map.of("FilterRules", Match.arrayWith(List.of(
                                Map.of("Name", "suffix", "Value", ".csv"),
                                Map.of("Name", "prefix", "Value", "orders/")))))))))));
    }

    @Test
    void glueTableUsesPartitionProjectionAndTheSharedDataContract() {
        template.hasResourceProperties("AWS::Glue::Table", Map.of("TableInput", Match.objectLike(Map.of(
                "Name", "orders",
                "PartitionKeys", List.of(Map.of("Name", "dt", "Type", "string")),
                "Parameters", Match.objectLike(Map.of("projection.enabled", "true", "projection.dt.type", "date")),
                "StorageDescriptor", Match.objectLike(Map.of("Columns", Schema.GLUE_COLUMNS.entrySet().stream()
                        .map(c -> Map.of("Name", c.getKey(), "Type", c.getValue())).toList()))))));
    }

    @Test
    void athenaQueriesHaveACostLimitAndSavedReports() {
        template.hasResourceProperties("AWS::Athena::WorkGroup", Map.of("WorkGroupConfiguration", Match.objectLike(Map.of(
                "BytesScannedCutoffPerQuery", 1_000_000_000, "EnforceWorkGroupConfiguration", true))));
        template.resourceCountIs("AWS::Athena::NamedQuery", DataLakeStack.queryFiles().size());
    }

    @Test
    void failedEventsAreKeptForTwoWeeks() {
        template.hasResourceProperties("AWS::SQS::Queue", Map.of("MessageRetentionPeriod", 14 * 24 * 3600));
    }
}
