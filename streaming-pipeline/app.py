import os
from dotenv import load_dotenv
from pyspark.sql.functions import when, isnan

# =========================
# ENV SETUP (Windows Fix)
# =========================
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.30.7-hotspot"
os.environ["PATH"] = os.environ["JAVA_HOME"] + r"\bin;" + os.environ["PATH"]

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"
os.environ["HADOOP_OPTS"] = "-Dhadoop.native.lib=false"

os.environ["PYSPARK_PYTHON"] = "python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

# =========================
# LOAD ENV
# =========================
load_dotenv()

jdbc_url = os.getenv("DB_URL")
jdbc_user = os.getenv("DB_USER")
jdbc_password = os.getenv("DB_PASSWORD")
kafka_server = os.getenv("KAFKA_SERVER")

# =========================
# SPARK
# =========================
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, avg, current_timestamp
from pyspark.sql.types import StructType, StringType, IntegerType

spark = SparkSession.builder \
    .appName("StreamingPipeline") \
    .master("local[*]") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
        "com.mysql:mysql-connector-j:8.0.33"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# =========================
# MYSQL READ (BIO)
# =========================
bio_df = spark.read.format("jdbc").options(
    url=jdbc_url,
    dbtable="athlete_bio",
    user=jdbc_user,
    password=jdbc_password,
    driver="com.mysql.cj.jdbc.Driver"
).load().filter(
    col("height").isNotNull() &
    col("weight").isNotNull()
)

# =========================
# MYSQL READ (EVENTS)
# =========================
events_df = spark.read.format("jdbc").options(
    url=jdbc_url,
    dbtable="athlete_event_results",
    user=jdbc_user,
    password=jdbc_password,
    driver="com.mysql.cj.jdbc.Driver"
).load()

# =========================
# SEND TO KAFKA (INITIAL LOAD)
# =========================
events_df.selectExpr("to_json(struct(*)) AS value") \
    .write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_server) \
    .option("topic", "athlete_event_results") \
    .save()

# =========================
# STREAM FROM KAFKA
# =========================
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_server) \
    .option("subscribe", "athlete_event_results") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType() \
    .add("athlete_id", IntegerType()) \
    .add("sport", StringType()) \
    .add("medal", StringType()) \
    .add("country_noc", StringType())

parsed_df = kafka_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumnRenamed("country_noc", "event_country_noc")

bio_df = bio_df.withColumnRenamed("country_noc", "bio_country_noc")

# =========================
# JOIN
# =========================
joined_df = parsed_df.join(bio_df, "athlete_id")

joined_df = joined_df.select(
    "sport",
    "medal",
    "sex",
    col("bio_country_noc").alias("country_noc"),
    "height",
    "weight"
)

# =========================
# AGGREGATION
# =========================
agg_df = joined_df.groupBy(
    "sport",
    "medal",
    "sex",
    "country_noc"
).agg(
    avg("height").alias("avg_height"),
    avg("weight").alias("avg_weight")
).withColumn(
    "timestamp",
    current_timestamp()
)

agg_df = agg_df.withColumn(
    "avg_height",
    when(isnan(col("avg_height")) | col("avg_height").isNull(), None)
    .otherwise(col("avg_height"))
).withColumn(
    "avg_weight",
    when(isnan(col("avg_weight")) | col("avg_weight").isNull(), None)
    .otherwise(col("avg_weight"))
)

# =========================
# FOREACH BATCH
# =========================
def foreach_batch_function(batch_df, batch_id):

    print(f"Processing batch {batch_id}")

    batch_df.selectExpr("to_json(struct(*)) AS value") \
        .write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_server) \
        .option("topic", "output_topic") \
        .save()

    try:
        batch_df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", "aggregated_results") \
            .option("user", jdbc_user) \
            .option("password", jdbc_password) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .mode("append") \
            .save()

    except Exception as e:
        print(f"MySQL write failed (batch {batch_id}): {e}")


print("=== DB DATA CHECK ===")

spark.read.format("jdbc").options(
    url=jdbc_url,
    dbtable="aggregated_results",
    user=jdbc_user,
    password=jdbc_password,
    driver="com.mysql.cj.jdbc.Driver"
).load().show(truncate=False)

# =========================
# STREAM START
# =========================
query = agg_df.writeStream \
    .foreachBatch(foreach_batch_function) \
    .outputMode("update") \
    .option("checkpointLocation", "checkpoint") \
    .start()

query.awaitTermination()
