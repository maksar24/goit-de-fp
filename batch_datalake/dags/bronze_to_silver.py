from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower


def run_bronze_to_silver():

    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()

    tables = ["athlete_bio", "athlete_event_results"]

    def clean_text(df):
        for c, t in df.dtypes:
            if t == "string":
                df = df.withColumn(c, lower(trim(col(c))))
        return df

    for table in tables:

        input_path = f"/opt/airflow/data/bronze/{table}"
        output_path = f"/opt/airflow/data/silver/{table}"

        df = spark.read.parquet(input_path)

        df = clean_text(df)
        df = df.dropDuplicates()

        print(f"\n===== SILVER: {table} =====")
        df.show(10, truncate=False)

        df.write.mode("overwrite").parquet(output_path)

    spark.stop()


if __name__ == "__main__":
    run_bronze_to_silver()