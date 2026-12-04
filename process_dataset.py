import pyspark_huggingface
from pyspark.sql import SparkSession, functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("Project")
        .config("spark.driver.memory", "10g")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.python.worker.faulthandler.enabled", "true")
        .getOrCreate()
    )

    try:
        df = (
            spark.read
            .format("huggingface")
            .load("ziadatalabs/FreeAppointmentScheduling50M")
        )

        df = df.withColumn(
            "scheduled_datetime",
            F.to_timestamp(
                F.concat_ws(
                    " ",
                    F.col("scheduled_date"),
                    F.col("scheduled_time")
                ),
                "yyyy-MM-dd HH:mm"
            )
        )

        df = df.withColumn(
            "day_of_week",
            F.date_format("scheduled_datetime", "EEEE")
        )

        hour = F.hour("scheduled_datetime")

        df = df.withColumn(
            "day_parts",
            F.when(hour < 11, "Early Morning")
             .when(hour < 14, "Midday")
             .otherwise("Afternoon")
        )

        appointments_by_weekday = (
            df.groupBy("day_of_week")
              .agg(F.count("*").alias("total_appointments"))
        )

        appointments_by_weekday.toPandas().to_csv(
            "appointments_by_weekday.csv",
            index=False
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()