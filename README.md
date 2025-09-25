## DynamoDB → S3 CDC Architecture (Diagram & Data Flow)

![DynamoDB to S3 CDC Architecture](doc/thumbnail.jpg)

This repository demonstrates a Change Data Capture (CDC) architecture for streaming updates from DynamoDB into Amazon S3 for downstream analytics. It showcases an end-to-end data flow where DynamoDB Streams emit item mutations, AWS Pipes capture and batch events, and Kinesis Data Firehose delivers them to S3. A Lambda transform converts DynamoDB images into newline-delimited JSON (NDJSON) format, ensuring compatibility with Hudi and other ingestion pipelines. Data lands in a raw zone on S3 using date-based partitioning (year=YYYY/month=MM/day=DD), providing operational simplicity while supporting re-partitioning by business keys for optimized query performance.

- **Purpose**: Move change events from DynamoDB into S3 raw storage for downstream Hudi ingestion.
- **Flow shown in the diagram**:
  - **DynamoDB Table**: Source of truth; item mutations produce events on **DynamoDB Streams**.
  - **AWS Pipes**: Subscribes to the stream and forwards batched events with low latency to the target.
  - **Kinesis Data Firehose**: Acts as the delivery stream to S3 and invokes a **Lambda Transform** to convert DynamoDB images into NDJSON lines.
  - **Amazon S3 (Raw Zone)**: Receives NDJSON files in date-partitioned prefixes per table; this is the landing area consumed by Hudi jobs.

### Raw zone partitioning

- **Generic layout** (by delivery time):
  - `s3://<raw-bucket>/raw/<table-name>/year=YYYY/month=MM/day=DD/part-*.json`
- **Examples**:
  - `s3://data-lake-raw/raw/orders/year=2025/month=09/day=25/part-00001.json`
  - `s3://data-lake-raw/raw/user_activity/year=2025/month=09/day=26/part-00042.json`
- **Notes**:
  - Files are NDJSON, uncompressed, suitable for downstream ingestion (e.g., Hudi jobs).
  - Partitioning is date-based for operational simplicity; downstream processes may re-partition by business columns as needed.


