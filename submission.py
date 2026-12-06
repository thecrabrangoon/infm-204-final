'''
Please read the python_instructions.md file before running this code.
The python_instructions.md file contains the instructions to run this file.
'''

# importing libraries
import pyspark_huggingface
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col, sum, count
from huggingface_hub import hf_hub_download


def main():
    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("Project")
            .config("spark.driver.memory", "10g")
            .config("spark.sql.shuffle.partitions", "64")
            .getOrCreate()
        )

        local_file = hf_hub_download(
            repo_id="ziadatalabs/FreeAppointmentScheduling50M",
            filename="appointments_50M.parquet",
            repo_type="dataset"
        )

	# truncate the dataset to the first 1,000 rows and read
        df = spark.read.parquet(local_file).limit(1000)

        # displays the columns and top 5 rows for initial inspection
        print(df.columns)
        df.printSchema()
        df.limit(5).show(truncate=False)

        # checking for misspells
        df.groupBy("appointment_type").count().orderBy(F.desc("count")).show()
        df.groupBy("appointment_status").count().show()
        df.groupBy("department").count().show()

        # checking for null values
        df.select([sum(col(c).isNull().cast('int')).alias(c) for c in df.columns]).show()

        # checks for duplicates
        duplicates = (df.groupBy("appointment_id").agg(count("*").alias("row_count")).filter(col("row_count")>1)).show()

        # checking for negative values
        negatives = df.filter(
            (F.col("wait_time_minutes") < 0)
            | (F.col("booking_lead_time_days") < 0)
            | (F.col("duration_minutes") < 0)
        )
        negatives.show()

        # checking for decimal values because the wait_time_minutes column is a float value
        df.select(
            F.sum(
                (F.col("wait_time_minutes") != F.floor(F.col("wait_time_minutes"))).cast("int")
            ).alias("non_integer_wait_times")
        ).show()
        # can not convert column to integer because some have decimal values

        # checks for value type in date and time
        df.printSchema()
        df.select("scheduled_date", "scheduled_time").show(5)
        # both columns are string values

        # creates new column with time and date with appropriate formatting
        df = df.withColumn(
            "scheduled_datetime",
            F.to_timestamp(
                F.concat_ws(" ", F.col("scheduled_date"), F.col("scheduled_time")),
                "yyyy-MM-dd HH:mm"
            )
        )

        # creates 2 new columns using the previous created column: day of the week and parts of the day
        df = df.withColumn("day_of_week", F.date_format("scheduled_datetime", "EEEE"))
        hour=F.hour("scheduled_datetime")
        df = df.withColumn("day_parts", F.when(hour<11, "Early Morning").when(hour<14, "Midday").otherwise("Afternoon"))

        # checking the newly created columns
        print(df.columns)
        df.printSchema()
        df.limit(5).show(truncate=False)

        # writing the cleaned dataset, with the added columns to parquet format
        # currently disabled as it requires extensive setup of Hadoop
        # df.write.mode("overwrite").parquet("sanitized_data.parquet")

        # example of creating a smaller datatset and creating a csv file with a specific column
        # this part of the code can be changed depending on the column needed
        appointments_by_weekday = (df.groupby("day_of_week").agg(F.count("*").alias("total_appointments")))
        appointments_by_weekday.toPandas().to_csv("appointments_by_weekday.csv", index=False)

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()


