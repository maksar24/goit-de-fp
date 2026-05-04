from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, current_timestamp, col, isnan


def run_silver_to_gold():

    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()

    bio = spark.read.parquet("/opt/airflow/data/silver/athlete_bio")
    events = spark.read.parquet("/opt/airflow/data/silver/athlete_event_results")

    # ✅ FIX 1: прибираємо конфлікт колонок ДО join
    bio = bio.select(
        "athlete_id",
        col("country_noc").alias("bio_country_noc"),
        "height",
        "weight",
        "sex"
    )

    events = events.select(
        "athlete_id",
        col("country_noc").alias("event_country_noc"),
        "sport",
        "medal"
    )

    # join
    joined = events.join(bio, "athlete_id", "inner")

    # filter
    joined = joined.filter(
        col("weight").isNotNull() &
        col("height").isNotNull() &
        (~isnan(col("weight"))) &
        (~isnan(col("height")))
    )

    # aggregate
    gold = joined.groupBy(
        "sport",
        "medal",
        "sex",
        "bio_country_noc"
    ).agg(
        avg("weight").alias("avg_weight"),
        avg("height").alias("avg_height")
    ).withColumn(
        "timestamp",
        current_timestamp()
    )

    print("===== GOLD RESULT =====")
    gold.show(truncate=False)

    gold.write.mode("overwrite").parquet("/opt/airflow/data/gold/avg_stats")

    spark.stop()


if __name__ == "__main__":
    run_silver_to_gold()