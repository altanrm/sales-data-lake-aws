# Sales Data Lake on AWS

[![CI](https://github.com/altanrm/sales-data-lake-aws/actions/workflows/ci.yml/badge.svg)](https://github.com/altanrm/sales-data-lake-aws/actions/workflows/ci.yml)

I wanted a project that looks like the data work a real company does, so this is a small data lake for an imaginary online shop, written in Java 21. Every day the shop exports its orders as a CSV file. When a file lands in Amazon S3, a Java Lambda function checks every row, puts the bad ones aside together with the reason, and writes the clean rows as Parquet files split by order date. After that the data can be queried with plain SQL in Athena. The AWS side is written with the AWS CDK (also in Java), so the whole setup can be created and removed with one command.

You don't need an AWS account to try it. The same pipeline code also runs on your own computer, with a local folder instead of S3 and DuckDB instead of Athena.

The orders are fake. The `generate` command creates them and adds the kind of mistakes real exports have: empty fields, broken dates, unknown currencies, duplicate lines.

## How the data flows

```mermaid
flowchart LR
    SHOP[Shop system<br/>daily CSV export] -->|upload| RAW[(S3 raw bucket<br/>orders/)]
    RAW -->|ObjectCreated event| LAMBDA[Lambda, Java 21<br/>validate + transform]
    LAMBDA -->|clean rows, Parquet| CUR[(S3 lake bucket<br/>curated/orders/dt=YYYY-MM-DD/)]
    LAMBDA -->|invalid rows + reason| QUA[(quarantine/)]
    LAMBDA -->|run summary JSON| REP[(reports/)]
    LAMBDA -. failed after 2 retries .-> DLQ[SQS dead-letter queue]
    GLUE[Glue Data Catalog<br/>table orders] -. describes .-> CUR
    ATHENA[Athena workgroup<br/>saved SQL reports] --> GLUE
```

What ends up where:

- `raw` bucket: the files exactly as they arrived. Kept for 30 days, then moved to cheaper storage and deleted after a year.
- `curated/orders/dt=YYYY-MM-DD/`: the clean rows as Parquet, one folder per order date.
- `quarantine/orders/`: rejected rows with their line number and reason, or whole rejected files. Kept for 90 days.
- `reports/orders/`: a small JSON summary for every processed file.

## What counts as a bad row

Every row is checked against the data contract in `Schema.java`. A rejected row is tagged with the first rule it breaks:

| Rule | Example of a value that gets rejected |
|---|---|
| All 12 columns are there and not empty | empty `customer_id` |
| `order_ts` looks like `YYYY-MM-DD HH:MM:SS` and is a real date | `2026-12-01 25:61:00`, `2026-02-30 10:00:00` |
| `quantity` is a whole number from 1 to 1,000 | `-2`, `1.5` |
| `unit_price` is positive with at most 2 decimals | `N/A`, `10.999` |
| `currency`, `category`, `payment_method`, `channel` and `status` have known values | `USD`, `shipped?` |
| A product appears only once per order | the same export line twice |

Rows that pass are cleaned a little: city names are unified (`"  istanbul "` and `"ISTANBUL"` both become `İstanbul`), prices become exact `BigDecimal`s and a `gross_amount = quantity × unit_price` column is added.

There is also a check for the whole file. If more than 20% of the rows are invalid, the export itself is probably broken, so the entire file goes to quarantine and nothing from it reaches the lake. Good data that is already in the lake is never overwritten by a broken re-upload.

## Running it on your computer

You need JDK 21. Maven is not needed, the Maven Wrapper downloads it.

```bash
git clone https://github.com/altanrm/sales-data-lake-aws.git
cd sales-data-lake-aws
./mvnw package          # Windows: mvnw.cmd package   (builds and runs the tests)

java -jar local/target/datalake.jar generate     # 14 days of exports in data/raw, one of them broken on purpose
java -jar local/target/datalake.jar ingest       # validate everything and write the lake to data/lake
java -jar local/target/datalake.jar report       # run the SQL reports in queries/
java -jar local/target/datalake.jar query "SELECT channel, COUNT(*) AS lines FROM orders GROUP BY channel"
```

Part of the output:

```text
file                       status           rows  valid rejected  message
orders_2026-12-01.csv      SUCCEEDED         472    455       17  17 invalid rows moved to quarantine
...
orders_2026-12-09.csv      SUCCEEDED         399    387       12  12 invalid rows moved to quarantine
orders_2026-12-10.csv      REJECTED_FILE     363    190      173  48% of rows are invalid (limit 20%); the export looks broken
orders_2026-12-11.csv      SUCCEEDED         370    357       13  13 invalid rows moved to quarantine
...
13 files ingested, 1 rejected. Lake: data/lake

== 02_revenue_by_category ==
   category  revenue_try  share_pct
Electronics   7259423.00       61.4
     Sports   1577417.50       13.3
       Home   1034695.90        8.7
    Fashion    942611.20        8.0
     Beauty    515753.70        4.4
      Books    309217.81        2.6
    Grocery    192903.80        1.6
```

Because the 10 December export was stopped, the daily revenue report shows almost nothing for that day. That is the point: someone looking at the numbers can see that a day is missing before they trust the totals. The fix is to export that file again and upload it.

Each processed file also leaves a summary in `data/lake/reports/orders/`:

```json
{
  "source_key" : "orders_2026-12-01.csv",
  "status" : "SUCCEEDED",
  "rows_read" : 472,
  "rows_valid" : 455,
  "rows_rejected" : 17,
  "rejection_reasons" : {
    "missing_value:customer_id" : 5,
    "invalid_currency" : 4,
    "invalid_price" : 3,
    "invalid_quantity" : 2,
    "duplicate_line" : 1,
    "invalid_status" : 1,
    "invalid_timestamp" : 1
  },
  "partitions" : [ "2026-11-30", "2026-12-01" ],
  "message" : "17 invalid rows moved to quarantine"
}
```

## Deploying to AWS

You need an AWS account, the [AWS CLI](https://aws.amazon.com/cli/) set up with `aws configure`, Node.js for the CDK command line tool, and Maven on your PATH (the CDK app is started with `mvn`).

```bash
./mvnw install          # builds the Lambda jar: pipeline/target/pipeline-1.0.0-lambda.jar
npm install -g aws-cdk
cd infra
cdk bootstrap           # only once per account and region
cdk deploy              # prints the bucket names at the end
```

Then upload the exports and watch them get processed:

```bash
aws s3 cp ../data/raw/ s3://<RawBucketName>/orders/ --recursive
aws s3 ls s3://<LakeBucketName>/reports/orders/
```

In the Athena console, pick the `sales-lake` workgroup. The four reports from `queries/` are under Saved queries and run against the `sales_lake.orders` table.

With the sample data the cost stays at a few cents. Lambda and S3 usage is tiny, and Athena charges for the data it scans, which Parquet and the date folders keep small. Each query is also capped at 1 GB. When you're done, `cdk destroy` removes everything.

## Why it's built this way

- The lake is split by order date, not by upload date. An order placed just before midnight and exported the next day still ends up in the right day's folder, and queries that filter on `dt` only read the folders they need.
- Parquet instead of CSV inside the lake, because it is compressed, stores real types (`decimal(12,2)` for money, `timestamp`) and lets Athena read only the columns a query uses. The Lambda writes Parquet with [parquet-floor](https://github.com/strategicblue/parquet-floor), which skips the large Hadoop libraries and keeps the function's jar small.
- Athena partition projection instead of a Glue crawler. Athena works out the folder locations from the date range in the table definition, so a new day can be queried right away and there is no crawler to schedule or pay for.
- Running the same file twice gives the same result. Output names come from the source file name, so processing a file again replaces its output instead of duplicating it. A corrected re-upload also removes the date folders the old version wrote that the new one no longer has.
- Bad data is kept, not thrown away. Rejected rows keep their line number and reason, so problems can be traced back to the system that produced them.
- Real failures are not lost. A file rejected by the quality check is a normal, reported result. An unexpected error makes the Lambda fail, S3 retries it twice and then the event waits in an SQS dead-letter queue.
- Permissions are kept small: the function can only read the raw bucket and write to the lake bucket. All buckets block public access, require TLS and are encrypted.
- The pipeline only talks to a small `Storage` interface with an S3 version and a local version, so the code I test on my laptop is the same code that runs in Lambda.
- Column names, allowed values and Glue types live in one place, `Schema.java`. The CDK app imports it to build the Glue table, and a test checks that the Parquet schema and the table still match.
- Money is `BigDecimal` everywhere, never `double`, and is stored in Parquet as an exact decimal.

## Project layout

```text
pipeline/   the code that runs in Lambda
  Schema.java        data contract: columns, allowed values, Parquet and Glue types
  Validation.java    row rules and cleaning
  Pipeline.java      one export in; Parquet, quarantine and report out
  Handler.java       Lambda entry point (S3 event -> pipeline)
  storage/           S3 and local-folder storage behind one interface
local/      runs everything on a laptop
  Generator.java     fake exports with realistic mistakes
  Cli.java           generate, ingest, report, query (DuckDB)
infra/      AWS CDK app: S3, Lambda, SQS, Glue, Athena, IAM
queries/    SQL reports, run by DuckDB locally and saved in Athena
```

## Tests

63 JUnit tests. They cover every validation rule, the file-level check, quarantine output, re-uploads and exact money values. The Lambda handler is tested against an in-memory fake of the AWS SDK's `S3Client`, including URL-encoded file names in S3 events. An end-to-end test generates two weeks of exports, ingests them and compares the DuckDB revenue report with the same sum done in plain Java. CDK assertion tests check encryption, the public access block, the S3 event filter, retries and the dead-letter queue, partition projection and the Athena cost limit (they need Node.js and are skipped without it). GitHub Actions runs all of this, runs the pipeline end to end and builds the CloudFormation template.

## Things I'd like to add

- Lambda SnapStart to cut the Java cold start, with before and after numbers
- A CloudWatch alarm that sends an e-mail when a file is rejected or something lands in the dead-letter queue
- A QuickSight dashboard on top of the Athena table
- Schema versions, so a new export format can be added without breaking old data

## How this was made

This is a personal project. I chose the problem it solves and decided what it should do, based on the areas I want to work in. I first wrote it in Python and later rebuilt it in Java. I built it with help from Claude (Anthropic's AI assistant): we talked through the design and exchanged ideas as the project moved forward, and I got Claude's help with the code and tests wherever I needed it, which in practice was a large part of them. Every change is built and tested automatically on GitHub Actions. If something looks wrong or you have a question, feel free to open an issue.

## License

MIT, see [LICENSE](LICENSE).
