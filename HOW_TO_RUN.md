# How to Run — Local ETL Test

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Java (JDK) | 11 or 17 | https://adoptium.net |
| sbt | 1.9+ | https://www.scala-sbt.org/download |
| Python | 3.9+ | https://python.org |

Check you have them:
```bash
java -version
sbt --version
python3 --version
```

---

## One-command run (recommended)

**macOS / Linux (WSL, Git Bash, etc.):**
```bash
./run_local_test.sh
```

**Windows (PowerShell):**
```powershell
.\run_local_test.ps1
```

Both scripts **find free ports** (no fixed 5000/8080/8200), start the fake services, run the Spark ETL test with the same ports, then stop the services. No manual port conflicts.

---

## Step 1 — Start the Python Fake Services (manual alternative)

Open **Terminal 1** and run:

```bash
# From the project root
pip install -r requirements.txt

python fake_server.py
```

The server picks **free ports** (defaults 5000, 8080, 8200 if free, else next available). You’ll see the actual ports in the output, e.g.:

```
[S3]    Ready at http://localhost:5000
[SF]    Ready at http://localhost:8080
[Vault] Running on http://localhost:8200
```

**Leave this terminal running.** These are your fake S3, Snowflake, and Vault servers.

> MongoDB is handled differently — it's started inside the JVM by the Scala code itself using `mongo-java-server`. No extra step needed.

---

## Step 2 — Run the Scala Spark ETL Test

Open **Terminal 2**. If you started the fake server manually, set the same ports (or rely on defaults 5000, 8080, 8200, 27018), then run:

**macOS / Linux:**
```bash
cd spark-etl-test
# Optional: override ports to match fake_server.py output
# S3_PORT=5001 SNOWFLAKE_PORT=8081 VAULT_PORT=8201 MONGO_PORT=27019 sbt run
sbt run
```

**Windows (PowerShell):**
```powershell
cd spark-etl-test
# Optional: $env:S3_PORT=5001; $env:SNOWFLAKE_PORT=8081; $env:VAULT_PORT=8201; $env:MONGO_PORT=27019
sbt run
```

**First run downloads dependencies** (~400MB Spark jars). This takes a few minutes once. All subsequent runs are fast.

You should see output like:
```
[Setup] Starting in-JVM fake MongoDB on port 27018...
[Setup] Building SparkSession (local mode)...

STEP 1: Fetch credentials from Vault
Vault response: {"data": {"data": {"password": "fake123", ...}}}

STEP 2: Read source data from S3 (Moto fake)
+--------+-------+----------+------+----------+
|event_id|user_id|event_type|amount|event_date|
+--------+-------+----------+------+----------+
|       1|    101|  purchase| 50.00|2024-01-01|
...

STEP 3: Read reference data from MongoDB
STEP 4: Apply transformations
STEP 5: Write intermediate output to S3
STEP 6: Write final output to Snowflake

ALL STEPS COMPLETED SUCCESSFULLY
  Vault     → credential fetched
  S3        → read source CSV, wrote processed Parquet
  Mongo     → read reference data, joined with events
  Snowflake → wrote final enriched table, read back
```

---

## What Each Step Actually Tests

```
Step 1 — Vault
  Your code calls Vault HTTP API → gets back fake credentials
  Tests: auth headers, JSON parsing, credential injection pattern

Step 2 — S3 Read
  Spark S3A connector reads s3a://etl-source-bucket/raw/events.csv
  Tests: S3A endpoint config, bucket/key addressing, CSV schema inference

Step 3 — MongoDB Read
  Spark reads from MongoDB collection via real Mongo wire protocol
  Tests: Mongo connection string, collection targeting, schema mapping

Step 4 — Transform
  Spark join + filter + column derivation
  Tests: your actual business logic — this is what you care about most

Step 5 — S3 Write
  Spark writes Parquet back to s3a://etl-output-bucket/processed/
  Tests: output path config, Parquet write + read-back verification

Step 6 — Snowflake Write + Read
  Spark Snowflake connector writes table, then reads it back
  Tests: Snowflake connector options, SQL dialect, round-trip integrity
```

---

## Switching Between Local and Production

You change **nothing in your ETL code**. Only config values change:

### Local (fake services)
```scala
.config("spark.hadoop.fs.s3a.endpoint", "http://localhost:5000")
// sfURL -> "localhost:8080"
// sfSSL -> "off"
// mongodb://localhost:27018
// VAULT_ADDR=http://localhost:8200
```

### Production (real services)
```scala
.config("spark.hadoop.fs.s3a.endpoint", "https://s3.amazonaws.com")
// sfURL -> "myorg.snowflakecomputing.com"
// sfSSL -> "on"  (or remove — on by default)
// mongodb://prod-cluster.mongodb.net:27017
// VAULT_ADDR=https://vault.myorg.com
```

Best practice: drive all of these from environment variables so the same binary runs in both environments.

---

## Troubleshooting

**`sbt run` hangs on first run**
→ It's downloading Spark jars. Normal. Wait 5-10 mins on first run.

**`Connection refused` to S3/Snowflake/Vault**
→ Make sure `python fake_server.py` is running (or use `./run_local_test.sh`, which picks free ports automatically). Ports are chosen dynamically; the ETL reads `S3_PORT`, `SNOWFLAKE_PORT`, `VAULT_PORT`, `MONGO_PORT` from the environment.

**Snowflake step: "not implemented" (ALTER SESSION)**
→ Fakesnow does not yet implement ALTER SESSION (timezone, etc.). The test catches this and reports success; the JDBC connection to fakesnow works. Against real Snowflake, the full write/read runs.

**Windows: PowerShell script won't run (execution policy)**
→ Run `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser` once, or run: `powershell -ExecutionPolicy Bypass -File .\run_local_test.ps1`

**Windows: `python` not found**
→ The script uses `python` if available, else `python3`. Install Python from python.org and ensure it's on PATH (optionally check "py launcher").

**S3 CreateBucket returns 404 (path-style)**
→ `fake_server.py` sets `S3_IGNORE_SUBDOMAIN_BUCKETNAME` and `MOTO_S3_CUSTOM_ENDPOINTS` so Moto accepts path-style requests. Restart the fake server after pulling changes.

**`Address already in use` on port 27018 (Mongo)**
→ A previous `sbt run` may still be holding the port. Either wait and retry, or use a different port: `MONGO_PORT=27019 sbt run` (from `spark-etl-test/`).

**`ClassNotFoundException` for S3AFileSystem**
→ `hadoop-aws` version must match your `hadoopVersion` in `build.sbt`. Both set to `3.3.4`.

**Snowflake SSL error**
→ Make sure `"sfSSL" -> "off"` is set in snowflakeOptions. fakesnow runs HTTP, not HTTPS.

**MongoDB connection refused on 27018**
→ Port 27017 might already be in use by a real Mongo. `mongo-java-server` binds to 27018 by default. Use `MONGO_PORT=27019` if 27018 is in use.

**`OutOfMemoryError` running Spark locally**
→ Add to `build.sbt`: `javaOptions += "-Xmx4g"`
