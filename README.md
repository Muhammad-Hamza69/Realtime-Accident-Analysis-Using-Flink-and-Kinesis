# 🚦 Realtime Accident Analysis Using Apache Flink & Amazon Kinesis

> **A complete beginner's guide** — follow every step in order and you'll have a fully running real-time accident data pipeline on AWS.

---

## 📋 Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture Explained](#2-architecture-explained)
3. [Repo Structure](#3-repo-structure)
4. [Prerequisites & Costs](#4-prerequisites--costs)
5. [Phase 1 — AWS Account & IAM Setup](#5-phase-1--aws-account--iam-setup)
6. [Phase 2 — Create S3 Buckets & Upload Dataset](#6-phase-2--create-s3-buckets--upload-dataset)
7. [Phase 3 — Create Kinesis Data Streams](#7-phase-3--create-kinesis-data-streams)
8. [Phase 4 — Run the Data Simulator (CloudShell)](#8-phase-4--run-the-data-simulator-cloudshell)
9. [Phase 5 — Set Up Kinesis Data Firehose](#9-phase-5--set-up-kinesis-data-firehose)
10. [Phase 6 — Kinesis Data Analytics (Apache Flink + Zeppelin)](#10-phase-6--kinesis-data-analytics-apache-flink--zeppelin)
11. [Phase 7 — AWS Glue Crawler & Athena](#11-phase-7--aws-glue-crawler--athena)
12. [Phase 8 — AWS Glue ETL (JSON to Parquet)](#12-phase-8--aws-glue-etl-json-to-parquet)
13. [Phase 9 — AWS Lambda Consumer](#13-phase-9--aws-lambda-consumer)
14. [Phase 10 — Amazon SNS Alerting](#14-phase-10--amazon-sns-alerting)
15. [Phase 11 — CloudWatch Metrics & Managed Grafana](#15-phase-11--cloudwatch-metrics--managed-grafana)
16. [Verify the Full Pipeline End-to-End](#16-verify-the-full-pipeline-end-to-end)
17. [Cleanup — Avoid Ongoing Charges](#17-cleanup--avoid-ongoing-charges)
18. [Troubleshooting](#18-troubleshooting)

---

## 1. Project Overview

### What does this project do?

This project simulates a **real-time US car accident reporting system**. It streams accident records row-by-row into AWS, processes them in real-time using Apache Flink, triggers email alerts for high-severity accidents (Severity > 4), and visualizes live metrics on Grafana dashboards.

### Architecture Diagram

![alt text](./Architecture.png)


## 2. Architecture Explained


**Component roles:**

- **CloudShell / Local Python** — Runs the Python simulation script; reads the CSV from S3 and streams each row as a JSON event into Kinesis Stream 1
- **Kinesis Stream 1** (`us-accidents-data-stream-01`) — Receives all raw accident events from the simulator; fan-out to both Firehose and Flink
- **Kinesis Data Firehose** — Reads from Stream 1 and auto-delivers raw JSON files to the S3 Raw Layer every 60 seconds (archive copy of everything)
- **S3 Raw Layer** — Stores 100% of raw unprocessed events; your full audit trail
- **Kinesis Data Analytics / Flink** — Reads from Stream 1; runs two parallel output paths: (1) writes Severity > 3 events to Stream 2, and (2) writes Severity > 3 events to S3 via the FileSink connector for Glue to process
- **Kinesis Stream 2** (`us-accidents-stream-02`) — Receives only filtered high-severity events from Flink; triggers Lambda
- **AWS Lambda** — Triggered by Stream 2; publishes custom metrics to CloudWatch and sends SNS emails for Severity > 4
- **SNS** — Sends email alerts for critical accidents
- **CloudWatch** — Stores custom metrics (accident count by severity, city, county)
- **Managed Grafana** — Live dashboards connected to CloudWatch
- **AWS Glue ETL** — Reads the Flink S3 output; converts JSON → Parquet; partitions by state/date/severity; writes clean data to S3 Analytics Layer; registers schema in Glue Data Catalog
- **S3 Analytics Layer** — Stores clean, partitioned Parquet files; optimized for fast cheap Athena queries
- **Amazon Athena** — Runs SQL queries on the Analytics Layer using the Glue Catalog as schema source



## 3. Repo Structure

```
Realtime-Accident-Analysis-Using-Flink-and-Kinesis/
│
├── data/                                         ← Folder for the CSV dataset
│
├── 01 - stream-data-app-simulation.py            ← Python producer; runs on Cloud9
│                                                    Reads CSV from S3, streams to Kinesis
│
├── 03 - sql-flink-us-accidents-demo-lab-2.zpln   ← Apache Zeppelin notebook
│                                                    Import this into KDA Studio
│                                                    Contains Flink SQL to filter accidents
│
├── 05 - lambda_function.py                       ← Lambda function code
│                                                    Reads from Kinesis Stream 2
│                                                    Publishes CloudWatch metrics
│                                                    Sends SNS alerts for Severity > 4
│
├── Architecture.jpg                              ← Architecture diagram image
└── README.md                                     ← Original basic README
```

> **Note:** Files are intentionally numbered 01, 03, 05 — there is no file 02 or 04. This is by design; they represent pipeline stages.

---

## 4. Prerequisites & Costs

### What you need before starting

- [ ] An **AWS account** (free tier eligible for most of this project)
- [ ] A **credit/debit card** on file with AWS (required even for free tier)
- [ ] A **valid email address** for SNS alerts
- [ ] The **US Accidents dataset** — download from [Kaggle: US Accidents (Dec 2020)](https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents) — you only need the 100-sample version or you can use the full dataset

### Estimated AWS costs

| Service | Estimated cost |
|---|---|
| Kinesis Data Streams | ~$0.015/hr per shard (use 1 shard) |
| Kinesis Data Analytics Studio | ~$0.44/hr when running — **STOP when not using** |
| S3 | < $0.01 for this dataset size |
| Lambda | Free tier covers this |
| CloudWatch | Free tier covers basic metrics |
| Managed Grafana | ~$9/month per active user |
| Cloud9 (t2.micro) | Free tier eligible |

> ⚠️ **Important:** Kinesis Data Analytics Studio is the most expensive component. Always **stop the Studio notebook** when you're done testing.

### Recommended AWS Region

Use **`us-east-1` (N. Virginia)** throughout this entire project. The simulator script is pre-configured for `us-east-1`.

> **Note:** The Flink notebook references `eu-west-1` in some places — you will update those to `us-east-1` when you import it.

---

## 5. Phase 1 — AWS Account & IAM Setup

### Step 1.1 — Log in to AWS Console

1. Go to [https://console.aws.amazon.com](https://console.aws.amazon.com)
2. Sign in with your account
3. In the **top-right corner**, click the region dropdown and select **US East (N. Virginia) — us-east-1**

### Step 1.2 — Create an IAM User (skip if you're the account owner using root)

> Best practice: don't use your root account. Create an IAM user with admin access.

1. In the search bar at the top, type `IAM` and click **IAM**
2. In the left menu, click **Users** → click **Create user**
3. Username: `accidents-project-user`
4. Check ✅ **Provide user access to the AWS Management Console**
5. Select **I want to create an IAM user**
6. Set a password → click **Next**
7. Select **Attach policies directly**
8. Search for and check ✅ `AdministratorAccess`
9. Click **Next** → **Create user**
10. **Save the login URL, username, and password** shown on the confirmation screen

### Step 1.3 — Create an IAM Role for Lambda

This role lets Lambda read from Kinesis and write to CloudWatch/SNS.

1. In IAM, click **Roles** → **Create role**
2. Select **AWS service** → Under use case, select **Lambda** → **Next**
3. Search and add these 4 policies (check each):
   - `AmazonKinesisFullAccess`
   - `CloudWatchFullAccess`
   - `AmazonSNSFullAccess`
   - `AWSLambdaKinesisExecutionRole`
4. Click **Next**
5. Role name: `lambda-accidents-execution-role`
6. Click **Create role**

---

## 6. Phase 2 — Create S3 Buckets & Upload Dataset

### Step 2.1 — Create the Raw Data Bucket

1. In the AWS search bar, type `S3` and click **S3**
2. Click **Create bucket**
3. Bucket name: `us-accidents-raw-useast1-YOUR_ACCOUNT_ID-dev`
   > Replace `YOUR_ACCOUNT_ID` with your actual 12-digit AWS account ID (visible in the top-right corner of the console)
   > Example: `us-accidents-raw-useast1-274614244619-dev`
4. Region: **US East (N. Virginia) us-east-1**
5. Leave all other settings as default
6. Click **Create bucket**

### Step 2.2 — Create the Analytics Bucket

1. Click **Create bucket** again
2. Bucket name: `us-accidents-analytics-useast1-YOUR_ACCOUNT_ID-dev`
3. Region: **us-east-1**
4. Click **Create bucket**

### Step 2.3 — Upload the Dataset to S3

1. Click on your **raw bucket** (`us-accidents-raw-useast1-...`)
2. Click **Create folder**
3. Folder name: `raw_us_accident_100samples`
4. Click **Create folder**
5. Click into the `raw_us_accident_100samples` folder
6. Click **Upload** → **Add files**
7. Select your downloaded CSV file (rename it to `US_Accidents_Dec20_updated_100samples.csv` if needed)
8. Click **Upload**

> ✅ **Verify:** You should now see the CSV file at path:
> `s3://us-accidents-raw-useast1-YOUR_ACCOUNT_ID-dev/raw_us_accident_100samples/US_Accidents_Dec20_updated_100samples.csv`

---

## 7. Phase 3 — Create Kinesis Data Streams

You need **two** Kinesis streams: one for raw input, one for filtered Flink output.

### Step 3.1 — Create Stream 1 (Input Stream)

1. In the AWS search bar, type `Kinesis` and click **Kinesis**
2. Under **Kinesis Data Streams**, click **Create data stream**
3. Data stream name: `us-accidents-data-stream-01`
4. Capacity mode: Select **Provisioned**
5. Provisioned shards: `1`
6. Click **Create data stream**
7. Wait until the status shows **Active** (takes ~30 seconds, refresh the page)

### Step 3.2 — Create Stream 2 (Flink Output Stream)

1. Click **Create data stream** again
2. Data stream name: `us-accidents-stream-02`
3. Capacity mode: **Provisioned**
4. Provisioned shards: `1`
5. Click **Create data stream**
6. Wait until status shows **Active**

> ✅ **Verify:** You should have two active streams:
> - `us-accidents-data-stream-01`
> - `us-accidents-stream-02`

---

## 8. Phase 4 — Run the Data Simulator (CloudShell)

AWS CloudShell is a free, browser-based terminal built directly into the AWS Console. Your AWS credentials are **automatically injected** — no configuration needed. This is the recommended approach.

> ⚠️ **AWS Cloud9 is deprecated for new accounts** as of July 25, 2024. If you see *"This account does not have access to the Cloud9 service"* — use CloudShell below instead.

---

### Step 4.1 — Open CloudShell

1. Log in to the **AWS Console**
2. Look for the **CloudShell icon** (`>_`) in the **top navigation bar**, to the right of the search bar
3. Click it — a terminal panel opens at the bottom of the screen
4. Wait ~20 seconds for it to initialize

---

### Step 4.2 — Install Dependencies

```bash
pip install boto3 python-dateutil aws-kinesis-agg --quiet
```

Wait for installation to complete (about 30 seconds).

---

### Step 4.3 — Create the Simulator Script Using nano

Run the following command to open the nano text editor and create the script file:

```bash
sudo nano script.py
```

Your terminal will switch to the nano editor (a blank screen with a toolbar at the bottom). Now **paste the entire code below** into it:

```python
import boto3
import csv
import json
import dateutil.parser as parser
from time import sleep
from datetime import datetime


# AWS Settings
s3 = boto3.client('s3', region_name = 'us-east-1')
s3_resource = boto3.resource('s3', region_name = 'us-east-1')
kinesis_client = boto3.client('kinesis', region_name='us-east-1')

# Env. variables; i.e. can be OS variables in Lambda
kinesis_stream_name = 'us-accidents-data-stream-01'
streaming_partition_key = 'Severity'


# Function can be converted to Lambda;
#   i.e. by iterating the S3-put events records; e.g. record['s3']['bucket']['name']
def stream_data_simulator(input_s3_bucket, input_s3_key):
    s3_bucket = input_s3_bucket
    s3_key = input_s3_key

    # Read CSV Lines and split the file into lines
    csv_file = s3_resource.Object(s3_bucket, s3_key)
    s3_response = csv_file.get()
    lines = s3_response['Body'].read().decode('utf-8').split('\n')

    for row in csv.DictReader(lines):
        try:
            # Convert to JSON, to make it easier to work in Kinesis Analytics
            line_json = json.dumps(row)
            json_load = json.loads(line_json)

            # Simple date casting:
            start_time_raw = parser.parse(json_load['Start_Time'])
            start_time_iso = start_time_raw.isoformat()
            json_load.update({'Start_Time':start_time_iso})

            end_time_raw = parser.parse(json_load['End_Time'])
            end_time_iso = end_time_raw.isoformat()
            json_load.update({'End_Time':end_time_iso})

            weather_time_raw = parser.parse(json_load['Weather_Timestamp'])
            weather_time_iso = weather_time_raw.isoformat()
            json_load.update({'Weather_Timestamp':weather_time_iso})

            # Adding fake txn ts:
            json_load['Txn_Timestamp'] = datetime.now().isoformat()

            # Write to Kinesis Streams:
            response = kinesis_client.put_record(StreamName=kinesis_stream_name,
                                                 Data=json.dumps(json_load),
                                                 PartitionKey=str(json_load[streaming_partition_key]))
            print(response)

            # Adding a temporary pause, for demo-purposes:
            sleep(0.250)

        except Exception as e:
            print('Error: {}'.format(e))

# Run stream:
# s3://us-accidents-raw-useast1-274614244619-dev/raw_us_accident_100samples/US_Accidents_Dec20_updated_100samples.csv
for i in range(0,3):
    stream_data_simulator(input_s3_bucket="us-accidents-raw-useast1-274614244619-dev",
                          input_s3_key="raw_us_accident_100samples/US_Accidents_Dec20_updated_100samples.csv")
```

> ⚠️ **Important:** On line near the bottom, replace `274614244619` with **your actual AWS account ID**.
> Find your account ID by opening a second CloudShell tab and running:
> ```bash
> aws sts get-caller-identity --query Account --output text
> ```

---

### Step 4.4 — Save and Exit nano

After pasting the code:

1. Press **`Ctrl + O`** — this writes (saves) the file
2. Press **`Enter`** — confirms the filename `script.py`
3. Press **`Ctrl + X`** — this exits the nano editor

You will return to the normal terminal prompt.

---

### Step 4.5 — Run the Simulator

```bash
python3 script.py
```

You should immediately start seeing HTTP 200 responses printed for each record sent to Kinesis, like this:

```
{'ShardId': 'shardId-000000000000', 'SequenceNumber': '496745...', 'ResponseMetadata': {'HTTPStatusCode': 200, ...}}
{'ShardId': 'shardId-000000000000', 'SequenceNumber': '496745...', 'ResponseMetadata': {'HTTPStatusCode': 200, ...}}
```

The script streams **100 records × 3 loops = 300 events**, with a 250ms pause between each record.

**Leave this running** and open the Kinesis console in a new browser tab to continue setup.

> ✅ **Verify:** Go to **Kinesis → Data Streams → us-accidents-data-stream-01 → Monitoring tab**. The **"Put Records"** graph should show incoming data spikes within 1–2 minutes.

---

## 9. Phase 5 — Set Up Kinesis Data Firehose

Firehose will automatically take records from Stream 1 and deliver them to S3 as JSON files (your Raw Layer).

### Step 5.1 — Create the Firehose Delivery Stream

1. In the AWS search bar, type `Kinesis` and click **Kinesis**
2. Under **Kinesis Data Firehose**, click **Create Firehose stream**
3. **Source:** Select **Amazon Kinesis Data Streams**
4. **Destination:** Select **Amazon S3**
5. Click **Browse** under Kinesis data stream → select `us-accidents-data-stream-01` → **Choose**
6. Firehose stream name: `us-accidents-firehose-raw-delivery`
7. Scroll down to **Destination settings**
8. **S3 bucket:** Click **Browse** → select `us-accidents-raw-useast1-YOUR_ACCOUNT_ID-dev`
9. **S3 bucket prefix:** `firehose-raw-data/`
10. Scroll to **Buffer hints:**
    - Buffer size: `1` MB
    - Buffer interval: `60` seconds
11. Click **Create Firehose stream**

> ✅ **Verify:** After 1–2 minutes, check your Raw S3 bucket under the `firehose-raw-data/` prefix. You should see JSON files appearing with timestamps in the folder structure.

---

## 10. Phase 6 — Kinesis Data Analytics (Apache Flink + Zeppelin)

This is the core real-time processing layer. Flink reads from Stream 1 and writes to **two destinations simultaneously:**

- **Path A → Kinesis Stream 2** (real-time alerting path → Lambda → CloudWatch/SNS)
- **Path B → S3 Analytics bucket** (batch analytics path → Glue Crawler → Athena)

Both outputs use the same `WHERE Severity > 3` filter — same data, different destinations, different time horizons.

---

### Step 6.1 — Create the KDA Studio Application

1. In the AWS search bar, type `Kinesis` → click **Kinesis**
2. Under **Managed Service for Apache Flink**, click **Create streaming application**
3. Select **Studio notebook** → click **Create Studio notebook**
4. Notebook name: `data-stream-01`
5. **AWS Glue database:** select `kinesis-database`

> ⚠️ This Glue database (`kinesis-database`) is where Flink auto-registers all tables it creates. It was automatically created when you set up Kinesis. If it doesn't appear in the dropdown, go to **AWS Glue → Databases → Create database**, name it `kinesis-database`, then come back here.

6. Click **Create Studio notebook**

> ⚠️ This takes 3–5 minutes to provision. Wait for the status to show **Ready**.

---

### Step 6.2 — Attach IAM Permissions to the Studio Notebook Role

The notebook needs access to Kinesis, S3, and Glue. The role is auto-created as `kinesis-analytics-data-stream-01-us-east-1`.

1. Go to **IAM → Roles**
2. Search for `kinesis-analytics-data-stream-01-us-east-1` and click on it
3. Click **Add permissions → Attach policies**
4. Search and attach all three:
   - `AmazonKinesisFullAccess`
   - `AmazonS3FullAccess`
   - `AWSGlueConsoleFullAccess`
5. Click **Add permissions**

---

### Step 6.3 — Start and Open the Studio Notebook

1. Go back to **Kinesis → Apache Flink (Managed) → Studio notebooks**
2. Select `data-stream-01`
3. Click **Run** → confirm in the dialog
4. Wait for status to change to **Running** (~2 minutes)
5. Click **Open in Apache Zeppelin**

---

### Step 6.4 — Import the Zeppelin Notebook

1. In the Zeppelin UI, click the **Import note** button (folder icon with an arrow, in the top area of the page)
2. Select **Import from JSON**
3. Upload the file **`sql-flink-hamza-914216784354.zpln`** (provided in this project — upload this file from your local machine)
4. Click **Import Note**
5. The notebook `sql-flink-hamza-914216784354` will appear in the list — click to open it

---

### Step 6.5 — Run the Notebook Paragraphs in Order

> ⚠️ **Critical:** You MUST run paragraphs in the exact order below. Do not skip or reorder.

**Before running — start the simulator in CloudShell:**
```bash
python3 script.py
```
Keep it running and printing HTTP 200 responses.

**Now run each paragraph in Zeppelin:**

**Paragraph 1 — Enable Checkpointing (Scala)**
```scala
%flink

import org.apache.flink.streaming.api.scala._
val env = StreamExecutionEnvironment.getExecutionEnvironment
env.enableCheckpointing(10000)
println("Checkpointing enabled: 10 second intervals")
```
Click **▶ Run** — you should see `Checkpointing enabled: 10 second intervals` printed.

> ⚠️ This paragraph MUST run first. Without checkpointing, the S3 filesystem sink never commits files and S3 stays empty.

**Paragraph 2 — Table Definitions (Input + Stream 2)**

Click **▶ Run** — you should see:
```
Table has been dropped.
Table has been created.
Table has been dropped.
Table has been created.
```

**Paragraph 3 — S3 Analytics Sink Table**

Click **▶ Run** — you should see:
```
Table has been dropped.
Table has been created.
```

**Paragraph 4 — STATEMENT SET (starts the streaming job)**

Click **▶ Run** — this starts the single unified Flink job that fans out to both Stream 2 and S3 simultaneously. The paragraph shows a blue progress bar and says **"FLINK JOB RUNNING"**.

> ✅ **Verify Stream 2:** Go to **Kinesis → Data Streams → us-accidents-data-stream-02 → Monitoring**. The "Get Records" graph should show data within 1–2 minutes.

> ✅ **Verify S3:** Go to **S3 → analytics bucket → analytics-output/**. After 60–90 seconds you should see folders like `State=CA/`, `State=TX/`, each containing `.json` files.

> ⚠️ **Remember:** Click **Stop** on the Studio notebook when you're not actively using it to avoid charges (~$0.44/hr while running).

---

## 11. Phase 7 — AWS Glue Crawler & Athena

Now that Firehose is writing raw data to S3, Glue crawls the S3 output to detect the schema and register it as a table. Athena then uses that table to run SQL queries.

> ⚠️ **Order matters:** Complete Phase 6 first and verify that files exist in `s3://us-accidents-analytics-.../analytics-output/` before running the Glue Crawler.

---

### Step 7.1 — Create a Glue IAM Role

1. Go to **IAM → Roles → Create role**
2. Trusted entity: **AWS service** → use case: **Glue**
3. Search and attach these two policies:
   - `AmazonS3FullAccess`
   - `AWSGlueServiceRole`
4. Click **Next**
5. Role name: `glue-accidents-etl-role`
6. Click **Create role**

---

### Step 7.2 — Create the Glue Crawler

1. In the AWS search bar, type `Glue` and click **AWS Glue**
2. In the left menu, click **Crawlers** → **Create crawler**
3. Name: `us-accidents-analytics-crawler`
4. Click **Next**
5. Click **Add a data source**
6. Data source: **S3**
7. S3 path: `s3://us-accidents-analytics-useast1-914216784354-dev/analytics-output/`
8. Click **Add an S3 data source** → **Next**
9. IAM role: select `glue-accidents-etl-role` → **Next**
10. Target database: select `kinesis-database`

> ⚠️ Use `kinesis-database` — this is the same database that Flink uses. This means both Flink's virtual stream tables AND the Glue-crawled S3 table all live in one database, and Athena can query all of them from the same place.

11. Click **Next** → **Create crawler**

---

### Step 7.3 — Run the Crawler

1. Select `us-accidents-analytics-crawler`
2. Click **Run**
3. Wait for **Status** to show `Completed` (1–2 minutes)
4. Go to **Glue → Databases → kinesis-database → Tables**
5. You should see a new table named `analytics_output` — click on it to verify:
   - **Location:** `s3://us-accidents-analytics-.../analytics-output/`
   - **Schema:** columns ID, Severity, City, County, State, Description, Txn_Timestamp
   - **Partition keys:** State

> ✅ This is different from the two empty virtual tables (`us_accidents_stream`, `us_accidents_stream_1_results`) that Flink registered. Those have no S3 location. This new table has a real S3 location and real schema.

---

### Step 7.4 — Set Up Athena Query Results Location

1. In the AWS search bar, type `Athena` and click **Athena**
2. Click **Settings → Manage**
3. Set query result location: `s3://us-accidents-analytics-useast1-914216784354-dev/athena-results/`
4. Click **Save**

---

### Step 7.5 — Query with Athena

1. In the **Query editor**, left panel:
   - Database: select `kinesis-database`
   - You should see `analytics_output` table listed
2. Run these queries:

**Query 1 — View raw data:**
```sql
SELECT *
FROM "kinesis-database"."analytics_output"
LIMIT 20;
```

**Query 2 — Count accidents by severity:**
```sql
SELECT severity, COUNT(*) AS accident_count
FROM "kinesis-database"."analytics_output"
GROUP BY severity
ORDER BY severity DESC;
```

**Query 3 — Top 10 cities with high-severity accidents:**
```sql
SELECT city, state, COUNT(*) AS total
FROM "kinesis-database"."analytics_output"
WHERE severity >= 4
GROUP BY city, state
ORDER BY total DESC
LIMIT 10;
```

**Query 4 — Accidents by state:**
```sql
SELECT state, COUNT(*) AS total
FROM "kinesis-database"."analytics_output"
GROUP BY state
ORDER BY total DESC;
```

3. Click **Run** on each — results appear at the bottom in seconds

> ✅ **Verify:** Results show accident data from the JSON files Flink wrote to S3, queried through the Glue catalog.

---

---

## 12. Phase 8 — AWS Glue ETL (JSON to Parquet)

Now that the Glue Crawler has registered the `analytics_output` table from Flink's S3 output, we use a Glue Visual ETL job to convert the raw JSON data into optimised Parquet format and register it as a new table (`flink_flink_output`) in the Glue Data Catalog for fast, cheap Athena queries.

---

### Step 8.1 — Create the Glue Visual ETL Job

1. In the AWS search bar, type `Glue` and click **AWS Glue**
2. In the left menu, under **Data Integration and ETL**, click **ETL jobs**
3. Click **Visual ETL**
4. A blank canvas opens — you will build the pipeline visually by adding three nodes

---

### Step 8.2 — Add the Data Source (Amazon S3 via Glue Data Catalog)

1. Click the **"+"** button on the canvas
2. Under **Sources**, select **Amazon S3**
3. In the right panel (**Data source properties**):
   - **S3 source type:** select **Data Catalog table**
   - **Database:** select `kinesis-database`
   - **Table:** select `analytics_output`
4. You should see a **Data preview** at the bottom showing columns: `id`, `severity`, `city`, `county`, `description`, `txn_timestamp`, `state`

---

### Step 8.3 — Add the Transform (Change Schema — Drop Severity)

1. Click the **"+"** button again
2. Under **Transforms**, select **Change Schema**
3. In the right panel (**Transform properties**):
   - **Node parents:** select `Amazon S3` (the source node)
   - In the **Change Schema (Apply mapping)** table, find the `severity` row
   - Check the **Drop** checkbox ✅ for `severity`
   - Leave all other columns (`id`, `city`, `county`, `description`, `txn_timestamp`, `state`) as-is with data type `string`

> ℹ️ We drop `severity` here because it is already captured as a dimension in CloudWatch metrics and as a partition in the analytics output. The Parquet table is optimised for city/state/description queries via Athena.

---

### Step 8.4 — Add the Data Target (Amazon S3 — Parquet output)

1. Click the **"+"** button again
2. Under **Targets**, select **Amazon S3**
3. In the right panel (**Data target properties**):
   - **Node parents:** select `Change Schema` (the transform node)
   - **Format:** `Parquet`
   - **Compression Type:** `Snappy`
   - **S3 Target Location:** `s3://us-accidents-analytics-useast1-YOUR_ACCOUNT_ID-dev/parquet-output/`
     > Replace `YOUR_ACCOUNT_ID` with your actual 12-digit AWS account ID
   - **Data Catalog update options:** select **"Create a table in the Data Catalog and on subsequent runs, update the schema and add new partitions"**
   - **File partitioning:** select **Autogenerate files (Recommended)**
   - **Database:** select `kinesis-database`
   - **Table name:** `flink_flink_output`

---

### Step 8.5 — Save and Run the ETL Job

1. Click **Save** (top right) — name the job `us-accidents-json-to-parquet`
2. Click **Run** (orange button, top right)
3. Go to the **Runs** tab to monitor progress
4. Wait for the run status to show **Succeeded** (takes 2–4 minutes)

> ✅ **Verify S3:** Go to **S3 → `us-accidents-analytics-useast1-YOUR_ACCOUNT_ID-dev` → `parquet-output/`** — you should see Parquet files written there.

> ✅ **Verify Glue Catalog:** Go to **Glue → Databases → `kinesis-database` → Tables** — you should see a new table `flink_flink_output` with:
> - **Location:** `s3://us-accidents-analytics-.../parquet-output/`
> - **Classification:** `Parquet`

---

### Step 8.6 — Query the Parquet Table with Athena

1. Go to **Athena → Query editor**
2. Set **Database** to `kinesis-database`
3. You should now see `flink_flink_output` in the table list
4. Run these queries:

**Query 1 — View Parquet data:**
```sql
SELECT *
FROM "kinesis-database"."flink_flink_output"
LIMIT 20;
```

**Query 2 — Count accidents by city:**
```sql
SELECT city, COUNT(*) AS total
FROM "kinesis-database"."flink_flink_output"
GROUP BY city
ORDER BY total DESC
LIMIT 10;
```

**Query 3 — Accidents by state:**
```sql
SELECT state, COUNT(*) AS total
FROM "kinesis-database"."flink_flink_output"
GROUP BY state
ORDER BY total DESC;
```

> ✅ **Verify:** Results are returned from the Parquet files — queries run faster and scan less data than the raw JSON `analytics_output` table.


## 13. Phase 9 — AWS Lambda Consumer

Lambda reads from Stream 2 (filtered high-severity events) and publishes metrics to CloudWatch, and sends SNS alerts.

### Step 9.1 — Create the SNS Topic First (needed for Lambda env vars)

1. In the AWS search bar, type `SNS` and click **Simple Notification Service**
2. Click **Create topic**
3. Type: **Standard**
4. Name: `us-accidents-high-severity-alerts`
5. Click **Create topic**
6. **Copy the Topic ARN** (looks like `arn:aws:sns:us-east-1:274614244619:us-accidents-high-severity-alerts`) — you'll need this in the next step

### Step 9.2 — Subscribe Your Email to SNS

1. Click on your topic `us-accidents-high-severity-alerts`
2. Click **Create subscription**
3. Protocol: **Email**
4. Endpoint: enter your email address
5. Click **Create subscription**
6. **Check your email inbox** and click the confirmation link from AWS

> ⚠️ You must confirm the subscription or alerts won't be delivered.

### Step 9.3 — Create the Lambda Function

1. In the AWS search bar, type `Lambda` and click **Lambda**
2. Click **Create function**
3. Select **Author from scratch**
4. Function name: `us-accidents-stream-processor`
5. Runtime: **Python 3.11**
6. Execution role: Select **Use an existing role** → choose `lambda-accidents-execution-role`
7. Click **Create function**

### Step 9.4 — Add the Lambda Code

1. In the Lambda function page, scroll down to **Code source**
2. Click on `lambda_function.py` in the file panel
3. **Delete all existing code** and paste the code from `05 - lambda_function.py`:

```python
from __future__ import print_function
from aws_kinesis_agg.deaggregator import iter_deaggregate_records
import base64
import json
import boto3
import os

# OS input variables:
cloudwatch_namespace = os.environ['cloudwatch_namespace']
cloudwatch_metric = os.environ['cloudwatch_metric']
topic_arn = os.environ['topic_arn']

# AWS Services
cloudwatch = boto3.client('cloudwatch', region_name='us-east-1')
sns = boto3.client('sns', region_name='us-east-1')

def lambda_handler(event, context):
    raw_kinesis_records = event['Records']
    record_count = 0

    for record in iter_deaggregate_records(raw_kinesis_records):
        try:
            payload = base64.b64decode(record['kinesis']['data'])
            json_document = json.loads(payload.decode('utf-8'))

            dimension_name_1 = 'severity_accident'
            dimension_value_1 = str(json_document['Severity'])
            dimension_name_2 = 'city_accident'
            dimension_value_2 = json_document['City']
            dimension_name_3 = 'county_accident'
            dimension_value_3 = json_document['County']

            cloudwatch_response = cloudwatch.put_metric_data(
                MetricData=[{
                    'MetricName': cloudwatch_metric,
                    'Dimensions': [
                        {'Name': dimension_name_1, 'Value': dimension_value_1},
                        {'Name': dimension_name_2, 'Value': dimension_value_2},
                        {'Name': dimension_name_3, 'Value': dimension_value_3},
                    ],
                    'Unit': 'Count',
                    'Value': 1,
                    'StorageResolution': 1
                }],
                Namespace=cloudwatch_namespace
            )

            if json_document['Severity'] > 4:
                sns.publish(
                    TopicArn=topic_arn,
                    Message=str(json_document),
                    Subject='Alert with Severity {}!'.format(json_document['Severity'])
                )
                print('Email notification sent, due high severity accident')

            print(cloudwatch_response)

        except Exception as e:
            print('Error when processing stream:')
            print(e)

        record_count += 1

    return 'Successfully processed {} records.'.format(record_count)
```

4. Click **Deploy** (orange button)

### Step 9.5 — Install the Lambda Dependency Layer

The code uses `aws_kinesis_agg` library. Add it as a layer:

1. In the Lambda function page, scroll down and click **Layers**
2. Click **Add a layer**
3. Select **Specify an ARN**
4. Use the public Kinesis Aggregation layer ARN for us-east-1:
   `arn:aws:lambda:us-east-1:336392948345:layer:AWSSDKPandas-Python311:1`
   
   > Alternatively, create a custom layer by packaging `aws-kinesis-agg` yourself using **CloudShell**:

   **a.** Open **AWS CloudShell** (click the `>_` icon in the top AWS Console navigation bar)

   **b.** Run these commands in CloudShell:
   ```bash
   mkdir layer && cd layer && mkdir python
   pip install aws-kinesis-agg -t python/
   zip -r kinesis_agg_layer.zip python/
   ```

   **c.** Once complete, download the zip to your local computer:
   - In CloudShell, click **Actions** (top right of the CloudShell panel)
   - Click **Download file**
   - Enter the path: `~/layer/kinesis_agg_layer.zip`
   - Click **Download** — the file saves to your local machine

   **d.** Now go to **Lambda → Layers → Create layer**:
   - Name: `kinesis-agg-layer`
   - Upload the `kinesis_agg_layer.zip` file you just downloaded
   - Compatible runtimes: select **Python 3.11**
   - Click **Create**

   **e.** Go back to your Lambda function → **Layers → Add a layer → Custom layers** → select `kinesis-agg-layer`

5. Click **Add**

### Step 9.6 — Configure Environment Variables

1. In the Lambda function, click the **Configuration** tab
2. Click **Environment variables** → **Edit** → **Add environment variable**
3. Add these three variables:

| Key | Value |
|---|---|
| `cloudwatch_namespace` | `USAccidentsPlatform` |
| `cloudwatch_metric` | `AccidentCount` |
| `topic_arn` | `arn:aws:sns:us-east-1:YOUR_ACCOUNT_ID:us-accidents-high-severity-alerts` |

4. Replace `YOUR_ACCOUNT_ID` with your actual account ID
5. Click **Save**

### Step 9.7 — Add Kinesis Stream 2 as a Trigger

1. In the Lambda function, click the **Configuration** tab → **Triggers** → **Add trigger**
2. Trigger source: **Kinesis**
3. Kinesis stream: select `us-accidents-stream-02`
4. Batch size: `100`
5. Starting position: **Latest**
6. Click **Add**

> ✅ **Verify:** Go to **Lambda → Monitor tab → View CloudWatch logs**. You should see log entries as records arrive from Stream 2.

---

### Step 9.8 — Test the Lambda Function (Kinesis Stream Template)

Before running the full pipeline, test that Lambda processes Kinesis records correctly using a built-in test template.

1. In the Lambda function page, click the **Test** tab (top of the page)
2. Select **Create new event**
3. Event name: `kinesis-test-event`
4. Under **Template**, click the dropdown and search for **`kinesis-get-records`** — select it
5. The editor auto-fills with a sample Kinesis event payload that looks like this:
   ```json
   {
     "Records": [
       {
         "kinesis": {
           "partitionKey": "partitionKey-03",
           "kinesisSchemaVersion": "1.0",
           "data": "SGVsbG8sIHRoaXMgaXMgYSB0ZXN0Lg==",
           "sequenceNumber": "49545115243490985018280067714973144582180062593244200961",
           "approximateArrivalTimestamp": 1428537600
         },
         "eventSource": "aws:kinesis",
         "eventVersion": "1.0",
         "eventID": "shardId-000000000000:49545115243490985018280067714973144582180062593244200961",
         "eventName": "aws:kinesis:record",
         "invokeIdentityArn": "arn:aws:iam::EXAMPLE",
         "awsRegion": "us-east-1",
         "eventSourceARN": "arn:aws:kinesis:us-east-1:account-id:stream/us-accidents-stream-02"
       }
     ]
   }
   ```
6. Click **Save**
7. Click **Test** (orange button)
8. Expand the **Execution result** panel that appears below

**Expected result:**
- Status: ✅ **Succeeded**
- The response shows: `"Successfully processed 1 records."`
- The log output shows the decoded record was processed without errors

> ℹ️ The test data (`SGVsbG8sIHRoaXMgaXMgYSB0ZXN0Lg==`) is a base64-encoded placeholder string — it won't publish real CloudWatch metrics or SNS alerts. The test simply confirms Lambda can receive, decode, and process a Kinesis record without crashing. Real data flows in when the simulator runs.

---

## 14. Phase 10 — Amazon SNS Alerting

This is already set up in Phase 8. Let's verify it works end-to-end.

### Step 10.1 — Verify SNS is Working

1. Re-run the Cloud9 simulator:
```bash
python stream_simulator.py
```

2. Check your **email inbox** — you should receive alerts with Subject: `Alert with Severity 5!` (for any accident with Severity > 4 in the dataset)

3. Each email will contain the full JSON record of the accident

> ✅ **Verify:** If no email arrives within 5 minutes, check Lambda CloudWatch logs for errors.

---

## 15. Phase 11 — CloudWatch Metrics & Managed Grafana

### Step 10.1 — Verify CloudWatch Metrics Exist

1. In the AWS search bar, type `CloudWatch` and click **CloudWatch**
2. In the left menu, click **Metrics → All metrics**
3. Under **Custom namespaces**, you should see `USAccidentsPlatform`
4. Click on it → click `AccidentCount`
5. Check the boxes next to some metrics to see the graphs

### Step 10.2 — Create a CloudWatch Dashboard

1. In CloudWatch, click **Dashboards** → **Create dashboard**
2. Name: `US-Accidents-Realtime`
3. Click **Create dashboard**
4. Select **Line** chart type → **Next**
5. Click **Custom namespaces → USAccidentsPlatform → AccidentCount**
6. Select a few metrics (by severity or city)
7. Click **Create widget**
8. Click **Save dashboard**

### Step 10.3 — Set Up Amazon Managed Grafana (Optional but Recommended)

> ⚠️ Managed Grafana costs ~$9/month. Skip this if you want to use CloudWatch dashboards only.

1. In the AWS search bar, type `Grafana` and click **Amazon Managed Grafana**
2. Click **Create workspace**
3. Workspace name: `accidents-grafana`
4. Authentication: **AWS IAM Identity Center (SSO)**
5. Follow the SSO setup wizard to create a user
6. Permission type: **Service managed**
7. Data sources: check ✅ **Amazon CloudWatch**
8. Click **Create workspace**
9. Once the workspace is **Active**, click **Open Grafana**
10. In Grafana, go to **Configuration → Data Sources → Add data source → CloudWatch**
11. Set region to `us-east-1` and click **Save & Test**
12. Create a new Dashboard:
    - Click **+** → **New Dashboard → Add new panel**
    - Data source: CloudWatch
    - Namespace: `USAccidentsPlatform`
    - Metric: `AccidentCount`
    - Dimension: `severity_accident`
    - Click **Apply**

---

## 16. Verify the Full Pipeline End-to-End

Run this checklist to confirm everything is working:

### End-to-End Test

1. **Start the simulator** in Cloud9:
   ```bash
   python stream_simulator.py
   ```

2. **Check Stream 1** — Kinesis console → `us-accidents-data-stream-01` → Monitoring → **Put Records** graph shows activity ✅

3. **Check Firehose** — S3 bucket `us-accidents-raw-...` → `firehose-raw-data/` folder shows new JSON files ✅

4. **Check Flink** — Zeppelin notebook INSERT job is running (no error message in the paragraph) ✅

5. **Check Stream 2** — Kinesis console → `us-accidents-stream-02` → Monitoring → **Get Records** shows data (only high-severity records) ✅

6. **Check Lambda** — Lambda → Monitor → Invocations graph shows executions ✅

7. **Check CloudWatch** — Custom metrics `USAccidentsPlatform/AccidentCount` have data points ✅

8. **Check Email** — Your inbox has SNS alert emails for Severity 5 accidents ✅

9. **Check Athena** — Query returns historical data from S3:
   ```sql
   SELECT COUNT(*) as total, severity FROM "us_accidents_db"."firehose_raw_data"
   GROUP BY severity ORDER BY severity;
   ```
   ✅

---

## 17. Cleanup — Avoid Ongoing Charges

**Run these steps when you're done** to stop ongoing charges:

### Stop (pause, not delete)

- **Flink Studio Notebook:** KDA → Studio Notebooks → select notebook → **Stop**
- **Cloud9:** will auto-hibernate after 30 minutes of inactivity

### Delete (permanent)

```
Order matters — delete in this sequence to avoid dependency errors:

1. Lambda → delete trigger (Kinesis trigger) first → then delete function
2. Kinesis Data Analytics → delete Studio notebook
3. Kinesis Data Firehose → delete delivery stream
4. Kinesis Data Streams → delete both streams (Stream 1 and Stream 2)
5. AWS Glue → stop any running ETL jobs → delete ETL job → delete crawler → delete database
6. SNS → delete subscription → delete topic
7. S3 → empty both buckets first (all folders) → then delete buckets
8. Cloud9 → N/A (not used for new accounts)
   - If you used **EC2 (Option C)**: EC2 → Instances → select instance → **Terminate instance**
   - If you used **CloudShell**: nothing to delete (it auto-cleans after 120 days of inactivity)
9. Managed Grafana → delete workspace (if created)
10. IAM → delete roles created for this project
```

---

## 18. Troubleshooting

### Problem: "This account does not have access to the Cloud9 service"
**Solution:** AWS deprecated Cloud9 for new accounts on July 25, 2024. Use **AWS CloudShell** instead — click the `>_` icon in the top AWS Console navigation bar. It's free, pre-authenticated, and requires zero setup. See Phase 4 for full steps.

### Problem: Simulator fails with `NoCredentialsError` in CloudShell
**Solution:** CloudShell credentials are auto-injected but can occasionally expire during a long session. Close and reopen CloudShell from the console nav bar to get a fresh session. Verify with `aws sts get-caller-identity`.

### Problem: Simulator fails with `ResourceNotFoundException` for Kinesis stream
**Solution:** Verify the stream name matches exactly. In the script, `kinesis_stream_name = 'us-accidents-data-stream-01'` must match the stream name in the Kinesis console.

### Problem: Flink SQL paragraph shows `Job was cancelled` error
**Solution:** This can happen if the stream doesn't exist or the IAM role lacks Kinesis permissions. Verify:
1. Both Kinesis streams are in **Active** state
2. The KDA Studio IAM role has `AmazonKinesisFullAccess` attached

### Problem: Lambda not receiving events from Stream 2
**Solution:** 
1. Check that Flink INSERT job is running (no errors in Zeppelin)
2. Check that the trigger in Lambda is enabled (Configuration → Triggers → should show **Enabled**)
3. Check Lambda CloudWatch logs for errors

### Problem: No email alerts from SNS
**Solution:**
1. Confirm you clicked the subscription confirmation link in your email
2. Check that `topic_arn` environment variable in Lambda has no extra spaces
3. Verify the dataset has records with Severity > 4 (check with Athena query)

### Problem: Glue Crawler finds no tables / zero records
**Solution:** The crawler ran before Flink wrote any files to S3. Make sure the Flink S3 sink paragraph (Phase 6, Step 6.5) is running and has been active for at least 2 minutes. Check `s3://us-accidents-analytics-.../flink-output/` for files. If files are there, re-run the crawler.

### Problem: Glue ETL job fails with `AccessDenied` on S3
**Solution:** The `glue-accidents-etl-role` is missing S3 permissions. Go to **IAM → Roles → glue-accidents-etl-role → Add permissions** and attach `AmazonS3FullAccess`. Re-run the ETL job.

### Problem: Athena returns `TABLE_NOT_FOUND` for `us_accidents_parquet`
**Solution:** The Glue ETL job hasn't completed yet, or didn't create the catalog table. Go to **Glue → ETL jobs → us-accidents-json-to-parquet → Runs** and check the status. If it failed, check the error logs. Re-run after fixing. Also verify the target table name in the ETL job's target node settings matches `us_accidents_parquet`.

### Problem: Flink S3 sink paragraph shows `Could not execute SQL statement` 
**Solution:** The `filesystem` connector requires the Flink job to have S3 write permissions. Go to **IAM → Roles → KinesisAnalyticsStudio-...** and add `AmazonS3FullAccess`. Also verify the S3 path in the SQL has no typos and the bucket exists.

### Problem: S3 bucket name error during creation
**Solution:** S3 bucket names must be globally unique across all AWS accounts. If your name is taken, add a random suffix: `us-accidents-raw-useast1-274614244619-dev-abc123`

---

## 🛠 Tech Stack Summary

| Tool | Version / Type | Purpose |
|---|---|---|
| Python | 3.9 | Data simulation script, Lambda function |
| Apache Flink | 1.13 (via KDA) | Real-time stream processing |
| Apache Zeppelin | 0.9.0 | Notebook UI for Flink SQL |
| AWS Kinesis Data Streams | — | Event streaming backbone |
| AWS Kinesis Firehose | — | Automated S3 data delivery |
| AWS Kinesis Data Analytics | Studio | Managed Flink environment |
| AWS Lambda | Python 3.11 | Serverless event consumer |
| Amazon S3 | — | Raw and analytics data lake layers |
| AWS Glue | — | Metadata catalog |
| Amazon Athena | — | Ad-hoc SQL on S3 |
| Amazon SNS | — | Email alerting |
| Amazon CloudWatch | — | Metrics and monitoring |
| Amazon Managed Grafana | — | Live dashboards |

---

## 📚 Key Concepts Recap

**Why does Flink write to TWO places?**
Flink writes filtered (Severity > 3) events to both Kinesis Stream 2 AND S3. Stream 2 is for immediate action — Lambda picks it up in milliseconds and fires alerts. S3 is for Glue to process in batch — nobody needs Athena historical queries in milliseconds, so batch is fine and much cheaper.

**Why Flink → Glue → Parquet instead of just querying Flink's raw JSON?**
Flink writes small rolling JSON files every 30 seconds. Querying thousands of tiny JSON files in Athena is slow and expensive — Athena charges per byte scanned. Glue ETL consolidates those files into large Parquet (columnar) files partitioned by State. A query like `WHERE state = 'TX'` then only scans the TX partition, not the whole dataset. Can be 100x cheaper.

---

*Built with AWS Kinesis, Apache Flink, AWS Lambda, Amazon SNS, and Amazon Managed Grafana.*
*Dataset: US Car Accidents (Moosavi et al., 2019-2023)*
