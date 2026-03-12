# Local ETL Fake Platform

## What Problem This Solves

When building a Spark-based ETL pipeline that connects to enterprise services like **S3/IBM COS**, **Snowflake**, **MongoDB**, and **HashiCorp Vault**, local development and testing is painful because:

- You cannot spin up real cloud infrastructure locally
- Deploying to a staging environment for every small code change is slow and expensive
- You cannot use Docker in many enterprise environments
- You don't want to write a separate fake codebase — your **real connector code must be tested unchanged**

This project solves that by running **lightweight fake servers locally** that speak the exact same protocol as the real services. Your Spark ETL code connects to `localhost` instead of the cloud — **zero code changes**.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Your Spark ETL Code                       │
│         (connectors unchanged — same as production)          │
└────────────┬──────────┬──────────┬──────────────────────────┘
             │          │          │          │
             ▼          ▼          ▼          ▼
        S3 / IBM    Snowflake   MongoDB    HashiCorp
          COS                              Vault
             │          │          │          │
             ▼          ▼          ▼          ▼
┌─────────────────────────────────────────────────────────────┐
│               Fake Data Platform (fake_server.py)            │
│                                                              │
│  Moto S3        fakesnow       mongomock      Flask          │
│  :5000          :8080          in-process     :8200          │
│  (S3 protocol)  (SF protocol)  (pymongo       (Vault REST)   │
│                                 wire proto)                  │
└─────────────────────────────────────────────────────────────┘
             Only env vars / config change between local & cloud
```

---

## How Each Fake Works

| Service | Fake | Protocol Match | How It Works |
|---|---|---|---|
| S3 / IBM COS | **Moto** (`moto_server`) | Full S3 XML API | Real HTTP server — boto3 and Spark S3A connector connect unchanged |
| Snowflake | **fakesnow** (`fakesnow -s`) | Snowflake HTTP connector protocol | Real HTTP server backed by DuckDB — Python `snowflake.connector` connects unchanged |
| MongoDB | **mongomock** | pymongo wire protocol (Python only) | In-process patch — `pymongo.MongoClient` replaced transparently. For Scala use `mongo-java-server` |
| HashiCorp Vault | **Flask mock** | Vault REST API (`/v1/secret/data/...`) | Thin HTTP server returning same JSON shape as real Vault — `hvac` SDK connects unchanged |

---

## Project Structure

```
local-etl-fake-platform/
│
├── fake_server.py          # Starts all fake services (S3, Snowflake, Vault)
├── requirements.txt        # Python dependencies
├── README.md               # This file
│
└── spark-etl-test/         # Scala Spark test project
    ├── build.sbt           # Spark + connector dependencies
    ├── project/
    │   └── build.properties
    └── src/main/scala/
        └── LocalETLTest.scala   # Connects to all fakes and exercises ETL logic
```

---

## Key Design Principle

> Only **environment variables and config** change between local and production.  
> Your connector code, your transformation logic, your sink code — **all identical**.

**Local:**
```
S3_ENDPOINT=http://localhost:5000
SNOWFLAKE_HOST=localhost
SNOWFLAKE_PORT=8080
VAULT_ADDR=http://localhost:8200
```

**Production:**
```
S3_ENDPOINT=https://s3.us-east-1.amazonaws.com
SNOWFLAKE_HOST=myorg.snowflakecomputing.com
SNOWFLAKE_PORT=443
VAULT_ADDR=https://vault.myorg.com
```

---

## What You Can Test Locally

- ✅ S3 read/write logic (CSV, Parquet, JSON)
- ✅ Snowflake table creation, inserts, selects, merges
- ✅ MongoDB collection reads and writes
- ✅ Vault secret retrieval and credential injection
- ✅ Spark transformation logic (joins, aggregations, filters)
- ✅ End-to-end ETL pipeline flow: Source → Transform → Sink

## What You Cannot Test Locally

- ❌ Snowflake-specific SQL features not supported by DuckDB
- ❌ Real network latency / throughput
- ❌ Scala Mongo connector (needs `mongo-java-server` instead of mongomock)
- ❌ IAM / role-based auth flows

---

## Quick Start

### 1. Start fake services

```bash
pip install -r requirements.txt
python fake_server.py
```

Keep this running (S3 on :5000, Snowflake on :8080, Vault on :8200).

### 2. Run Spark ETL test

In a second terminal:

```bash
cd spark-etl-test
sbt run
```

**One-command run** (picks free ports automatically):

- macOS/Linux: `./run_local_test.sh`
- Windows (PowerShell): `.\run_local_test.ps1`

See `HOW_TO_RUN.md` for full setup, Windows details, and troubleshooting.

---

## Dependencies

### Python (fake_server.py)

```
flask>=2.3.0          # Vault HTTP mock
moto[server]>=5.0.0   # S3 fake server (real S3 protocol)
fakesnow[server]>=0.9  # Snowflake fake server (real SF protocol)
mongomock>=4.3.0       # MongoDB in-process fake (Python only)
pymongo>=4.5.0         # MongoDB Python driver
hvac>=1.0.0            # HashiCorp Vault Python SDK (for testing)
```

### Scala / Spark (spark-etl-test)

```
Apache Spark 3.4.x
hadoop-aws            # S3A connector for Spark
spark-snowflake        # Snowflake Spark connector
mongo-spark-connector  # MongoDB Spark connector
mongo-java-server      # In-JVM fake MongoDB (for Scala tests)
```

---

## Notes

**Why not Docker?**  
Many enterprise environments block Docker for developers. All fakes here are pure Python servers or in-process patches — no containers required.

**Why not unittest.mock / MagicMock?**  
Python mocks patch at the object level and only work within the same Python process. They don't help with Spark's JVM connectors (Snowflake JDBC, MongoDB Spark connector) which bypass Python entirely and speak their own protocols over the network.

**Why not a single tool like LocalStack?**  
LocalStack is AWS-only. It won't cover MongoDB, Snowflake, or Vault. There is no single tool that emulates all enterprise data platform protocols — so we compose the smallest possible set of fakes, one per protocol.
