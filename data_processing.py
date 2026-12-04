import pyspark_huggingface
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col, sum, count

spark = (
    SparkSession.builder
    .appName("Project")
    .config("spark.driver.memory", "6g") 
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
)
df = spark.read.format("huggingface").load("ziadatalabs/FreeAppointmentScheduling50M")

#columns and top 5 rows
'''
print(df.columns)
df.printSchema()
df.limit(5).show(truncate=False)
+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
|appointment_id|patient_id|provider_id|department           |appointment_type|scheduled_date|scheduled_time|duration_minutes|booking_lead_time_days|appointment_status|wait_time_minutes|is_telehealth|
+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
|APT0000000000 |PT05150920|PROV00270  |radiology            |follow_up       |2024-11-18    |10:00         |60              |1                     |completed         |18.0             |false        |
|APT0000000001 |PT03219314|PROV00906  |physical_therapy     |routine_checkup |2024-03-15    |11:45         |20              |0                     |completed         |5.0              |false        |
|APT0000000002 |PT06582092|PROV02764  |obstetrics_gynecology|follow_up       |2024-07-10    |13:30         |30              |94                    |completed         |3.0              |true         |
|APT0000000003 |PT04363432|PROV01029  |orthopedics          |follow_up       |2024-05-24    |08:00         |30              |30                    |completed         |3.0              |false        |
|APT0000000004 |PT03547313|PROV00067  |cardiology           |new_patient     |2024-10-16    |14:00         |20              |4                     |completed         |37.0             |false        |
+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
'''

#no null values
'''
df.select([sum(col(c).isNull().cast('int')).alias(c) for c in df.columns]).show()
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
|             0|         0|          0|         0|               0|             0|             0|               0|                     0|                 0|                0|            0|
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
'''

#no duplicates found
'''
duplicates = (df.groupBy("appointment_id").agg(count("*").alias("row_count")).filter(col("row_count")>1)).show()

+--------------+---------+                                                      
|appointment_id|row_count|
+--------------+---------+
+--------------+---------+
'''



