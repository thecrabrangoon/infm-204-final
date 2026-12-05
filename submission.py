import pyspark_huggingface
from pyspark.sql import SparkSession, functions as F

def main():
    # Create the Spark session and load the dataset.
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

        # Display the columns and top five rows for initial inspection.
        print(df.columns)
        df.printSchema()
        df.limit(5).show(truncate=False)

        # Check categorical values.
        df.groupBy("appointment_type").count().orderBy(F.desc("count")).show()
        df.groupBy("appointment_status").count().show()
        df.groupBy("department").count().show()

        # Check for null values.
        df.select(
            [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
        ).show()

        # Check for duplicate appointment IDs.
        df.groupBy("appointment_id") \
            .agg(F.count("*").alias("row_count")) \
            .filter(F.col("row_count") > 1) \
            .show()

        # Check for negative numeric values.
        negatives = df.filter(
            (F.col("wait_time_minutes") < 0)
            | (F.col("booking_lead_time_days") < 0)
            | (F.col("duration_minutes") < 0)
        )
        negatives.show()

        # Check whether wait times contain decimal values.
        df.select(
            F.sum(
                (
                    F.col("wait_time_minutes")
                    != F.floor(F.col("wait_time_minutes"))
                ).cast("int")
            ).alias("non_integer_wait_times")
        ).show()

        # Inspect the date and time columns.
        df.printSchema()
        df.select("scheduled_date", "scheduled_time").show(5)

        # Create a timestamp from the separate date and time columns.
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

        # Create day-of-week and time-of-day categories.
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

        # Inspect the newly created columns.
        print(df.columns)
        df.printSchema()
        df.limit(5).show(truncate=False)

        # Create a smaller result and save it as a CSV file.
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
