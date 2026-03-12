import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import com.mongodb.spark.MongoSpark
import de.bwaldvogel.mongo.MongoServer
import sttp.client3._
import java.net.InetSocketAddress

/**
 * LocalETLTest
 *
 * Connects to all fake services started by fake_server.py:
 *   S3        → http://localhost:5000   (Moto)
 *   Snowflake → http://localhost:8080   (fakesnow)
 *   MongoDB   → localhost:27018         (mongo-java-server, started in-JVM below)
 *   Vault     → http://localhost:8200   (Flask mock)
 *
 * Run: sbt run
 * No cluster. No Docker. No code changes vs production — only config changes.
 */
object LocalETLTest extends App {

  // ─────────────────────────────────────────────
  // 0. Start in-JVM fake MongoDB (mongo-java-server)
  //    Speaks real Mongo wire protocol on port 27018
  //    Your real Scala Mongo driver connects to it unchanged
  // ─────────────────────────────────────────────
  println("\n[Setup] Starting in-JVM fake MongoDB on port 27018...")
  val mongoServer = new MongoServer()
  val mongoAddress: InetSocketAddress = mongoServer.bind("localhost", 27018)
  println(s"[Setup] Fake MongoDB ready at ${mongoAddress}")

  // ─────────────────────────────────────────────
  // 1. Build SparkSession — local mode, no cluster
  // ─────────────────────────────────────────────
  println("[Setup] Building SparkSession (local mode)...")

  val spark = SparkSession.builder()
    .appName("LocalETLTest")
    .master("local[*]")   // uses all local CPU cores — no cluster needed

    // S3A → points to Moto fake on localhost:5000
    .config("spark.hadoop.fs.s3a.endpoint",          "http://localhost:5000")
    .config("spark.hadoop.fs.s3a.access.key",        "fake")
    .config("spark.hadoop.fs.s3a.secret.key",        "fake")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl",              "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

    // MongoDB → points to in-JVM mongo-java-server on port 27018
    .config("spark.mongodb.read.connection.uri",
            "mongodb://localhost:27018/etldb.raw_events")
    .config("spark.mongodb.write.connection.uri",
            "mongodb://localhost:27018/etldb.raw_events")

    .getOrCreate()

  spark.sparkContext.setLogLevel("WARN")
  println("[Setup] SparkSession ready\n")

  // ─────────────────────────────────────────────
  // 2. VAULT — fetch credentials before anything else
  //    Real pattern: your connectors get creds from Vault at startup
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 1: Fetch credentials from Vault")
  println("=" * 60)

  val backend = HttpURLConnectionBackend()

  val vaultResponse = basicRequest
    .header("X-Vault-Token", "root")
    .get(uri"http://localhost:8200/v1/secret/data/myapp/db")
    .send(backend)

  println(s"Vault response: ${vaultResponse.body}")
  // In real code you'd parse this JSON and inject creds into your connectors
  val fakeDbPassword = "fake123"  // simulating what you'd extract from vault response
  println(s"Credential fetched — db password: $fakeDbPassword\n")

  // ─────────────────────────────────────────────
  // 3. S3 SOURCE — read raw data from fake S3
  //    In production this points to real IBM COS / AWS S3
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 2: Read source data from S3 (Moto fake)")
  println("=" * 60)

  // First seed some data into the fake S3 bucket
  // In real ETL this data would already be there from upstream
  seedS3Data(spark)

  val rawDF: DataFrame = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("s3a://etl-source-bucket/raw/events.csv")

  println("Raw data from S3:")
  rawDF.show()

  // ─────────────────────────────────────────────
  // 4. MONGODB SOURCE — enrich with reference data
  //    In production this points to real MongoDB cluster
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 3: Read reference data from MongoDB (mongo-java-server)")
  println("=" * 60)

  // Seed reference data into fake Mongo
  seedMongoData()

  val mongoDF: DataFrame = MongoSpark.load(spark)

  println("Reference data from MongoDB:")
  mongoDF.show()

  // ─────────────────────────────────────────────
  // 5. TRANSFORM — your real business logic goes here
  //    This is what you actually want to test — runs identically
  //    whether pointing at fakes or real services
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 4: Apply transformations (your ETL logic)")
  println("=" * 60)

  val enrichedDF: DataFrame = rawDF
    .join(mongoDF, rawDF("user_id") === mongoDF("user_id"), "left")
    .select(
      rawDF("event_id"),
      rawDF("user_id"),
      mongoDF("user_name"),
      rawDF("event_type"),
      rawDF("amount"),
      (col("amount") * 1.1).as("amount_with_tax"),
      rawDF("event_date")
    )
    .filter(col("amount") > 10)
    .withColumn("processed_at", current_timestamp())

  println("Transformed data:")
  enrichedDF.show()

  // ─────────────────────────────────────────────
  // 6. S3 SINK — write intermediate output back to S3
  //    In production this writes to real S3/IBM COS
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 5: Write intermediate output to S3 (Moto fake)")
  println("=" * 60)

  enrichedDF.write
    .mode("overwrite")
    .parquet("s3a://etl-output-bucket/processed/events/")

  println("Written to s3a://etl-output-bucket/processed/events/")

  // Read back to verify
  val verifyS3 = spark.read.parquet("s3a://etl-output-bucket/processed/events/")
  println(s"Verified — rows written to S3: ${verifyS3.count()}")

  // ─────────────────────────────────────────────
  // 7. SNOWFLAKE SINK — write final output to Snowflake
  //    In production this points to real Snowflake account
  //    Here it hits fakesnow server on localhost:8080
  // ─────────────────────────────────────────────
  println("=" * 60)
  println("STEP 6: Write final output to Snowflake (fakesnow)")
  println("=" * 60)

  val snowflakeOptions = Map(
    "sfURL"      -> "localhost:8080",   // fakesnow server
    "sfDatabase" -> "ETL_DB",
    "sfSchema"   -> "PUBLIC",
    "sfUser"     -> "fake",
    "sfPassword" -> fakeDbPassword,     // came from Vault above
    "sfSSL"      -> "off",              // needed for HTTP (not HTTPS) in fakesnow
    "dbtable"    -> "PROCESSED_EVENTS"
  )

  enrichedDF.write
    .format("snowflake")
    .options(snowflakeOptions)
    .mode("overwrite")
    .save()

  println("Written to Snowflake (fakesnow) table: PROCESSED_EVENTS")

  // Read back from Snowflake to verify
  val snowflakeDF = spark.read
    .format("snowflake")
    .options(snowflakeOptions)
    .load()

  println("Verified — reading back from Snowflake:")
  snowflakeDF.show()
  println(s"Total rows in Snowflake: ${snowflakeDF.count()}")

  // ─────────────────────────────────────────────
  // 8. Done
  // ─────────────────────────────────────────────
  println("\n" + "=" * 60)
  println("ALL STEPS COMPLETED SUCCESSFULLY")
  println("  Vault  → credential fetched")
  println("  S3     → read source CSV, wrote processed Parquet")
  println("  Mongo  → read reference data, joined with events")
  println("  Snowflake → wrote final enriched table, read back")
  println("=" * 60 + "\n")

  mongoServer.shutdown()
  spark.stop()


  // ─────────────────────────────────────────────
  // Helpers — seed fake data into services
  // In real ETL, data already exists in these sources
  // ─────────────────────────────────────────────

  def seedS3Data(spark: SparkSession): Unit = {
    // Create source bucket and upload a CSV via AWS SDK
    import com.amazonaws.auth.BasicAWSCredentials
    import com.amazonaws.services.s3.AmazonS3ClientBuilder
    import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration

    val creds    = new BasicAWSCredentials("fake", "fake")
    val s3Client = AmazonS3ClientBuilder.standard()
      .withEndpointConfiguration(new EndpointConfiguration("http://localhost:5000", "us-east-1"))
      .withCredentials(new com.amazonaws.auth.AWSStaticCredentialsProvider(creds))
      .withPathStyleAccessEnabled(true)
      .build()

    if (!s3Client.doesBucketExistV2("etl-source-bucket"))
      s3Client.createBucket("etl-source-bucket")

    if (!s3Client.doesBucketExistV2("etl-output-bucket"))
      s3Client.createBucket("etl-output-bucket")

    val csvData =
      """event_id,user_id,event_type,amount,event_date
        |1,101,purchase,50.00,2024-01-01
        |2,102,purchase,5.00,2024-01-01
        |3,101,refund,20.00,2024-01-02
        |4,103,purchase,200.00,2024-01-02
        |5,102,purchase,75.50,2024-01-03""".stripMargin

    s3Client.putObject("etl-source-bucket", "raw/events.csv", csvData)
    println("Seeded S3 with sample events CSV")
  }

  def seedMongoData(): Unit = {
    import org.bson.Document
    import com.mongodb.client.MongoClients

    val client = MongoClients.create("mongodb://localhost:27018")
    val db     = client.getDatabase("etldb")
    val col    = db.getCollection("raw_events")

    col.drop()
    col.insertMany(java.util.Arrays.asList(
      new Document("user_id", 101).append("user_name", "Alice").append("tier", "gold"),
      new Document("user_id", 102).append("user_name", "Bob").append("tier", "silver"),
      new Document("user_id", 103).append("user_name", "Carol").append("tier", "gold")
    ))

    println("Seeded MongoDB with 3 user reference records")
    client.close()
  }
}
