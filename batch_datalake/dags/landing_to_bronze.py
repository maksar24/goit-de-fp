from pyspark.sql import SparkSession


def run_landing_to_bronze():

    spark = SparkSession.builder.appName("landing_to_bronze").getOrCreate()

    base_path = "/opt/airflow/data/landing"

    files = {
        "athlete_bio": f"{base_path}/athlete_bio.csv",
        "athlete_event_results": f"{base_path}/athlete_event_results.csv"
    }

    output_base = "/opt/airflow/data/bronze"

    for name, path in files.items():

        print(f"\n===== PROCESSING: {name} =====")

        df = spark.read.csv(path, header=True, inferSchema=True)

        df.show(10, truncate=False)

        df.write.mode("overwrite").parquet(f"{output_base}/{name}")

    spark.stop()


if __name__ == "__main__":
    run_landing_to_bronze()