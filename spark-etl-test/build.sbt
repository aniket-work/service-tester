name := "spark-etl-local-test"
version := "0.1.0"
scalaVersion := "2.12.18"

// Spark runs locally — no cluster needed
val sparkVersion      = "3.4.1"
val hadoopVersion     = "3.3.4"
val snowflakeVersion  = "2.12.0-spark_3.4"
val mongoSparkVersion = "10.2.1"
val mongoJavaServer   = "1.44.0"

libraryDependencies ++= Seq(

  // --- Spark core ---
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql"  % sparkVersion,

  // --- S3A connector (lets Spark read/write s3a:// paths) ---
  "org.apache.hadoop"  % "hadoop-aws"            % hadoopVersion,
  "com.amazonaws"      % "aws-java-sdk-bundle"   % "1.12.540",

  // --- Snowflake Spark connector ---
  "net.snowflake" % "spark-snowflake_2.12" % snowflakeVersion,
  "net.snowflake" % "snowflake-jdbc"       % "3.13.30",

  // --- MongoDB Spark connector ---
  "org.mongodb.spark" %% "mongo-spark-connector" % mongoSparkVersion,

  // --- mongo-java-server: in-JVM fake MongoDB (no Docker needed) ---
  // Speaks real Mongo wire protocol — Scala Mongo driver connects unchanged
  "de.bwaldvogel" % "mongo-java-server" % mongoJavaServer,

  // --- HVac / Vault (Scala HTTP client to call Vault) ---
  "com.softwaremill.sttp.client3" %% "core" % "3.9.0"
)

// Run as a normal JVM app locally
fork := true

// Spark needs this to avoid reflection warnings on JDK 11+
javaOptions ++= Seq(
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED"
)

// Optional: add sbt-assembly plugin in project/plugins.sbt if you need fat JAR
// assembly / assemblyMergeStrategy := { ... }
