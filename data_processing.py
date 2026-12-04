import pyspark_huggingface
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import col, sum, count

spark = (
    SparkSession.builder
    .appName("Project")
    .config("spark.driver.memory", "10g") 
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .getOrCreate()
)
df = spark.read.format("huggingface").load("ziadatalabs/FreeAppointmentScheduling50M")

#display the columns and top 5 rows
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

#checking for misspells. nothing unuusal found
'''
df.groupBy("appointment_type").count().orderBy(F.desc("count")).show()
df.groupBy("appointment_status").count().show()
df.groupBy("department").count().show()
+----------------+--------+                                                     
|appointment_type|   count|
+----------------+--------+
|       follow_up|17501351|
| routine_checkup|10998619|
|     new_patient| 8997517|
|    consultation| 7499710|
|       procedure| 5002803|
+----------------+--------+
+------------------+--------+                                                   
|appointment_status|   count|
+------------------+--------+
|         completed|38960183|
|       rescheduled| 2999392|
|           no_show| 4038695|
|         cancelled| 4001730|
+------------------+--------+
+--------------------+--------+                                                 
|          department|   count|
+--------------------+--------+
|                 ent| 3001974|
|    physical_therapy| 3499530|
|          pediatrics| 6000400|
|obstetrics_gyneco...| 2999585|
|         orthopedics| 4998838|
|          cardiology| 4498403|
|       ophthalmology| 3496395|
|         dermatology| 3998993|
|    general_practice|14006474|
|           radiology| 3499408|
+--------------------+--------+
'''

#checking for null values, nothing here
'''
df.select([sum(col(c).isNull().cast('int')).alias(c) for c in df.columns]).show()
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
|             0|         0|          0|         0|               0|             0|             0|               0|                     0|                 0|                0|            0|
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
'''

#no duplicates found either
'''
duplicates = (df.groupBy("appointment_id").agg(count("*").alias("row_count")).filter(col("row_count")>1)).show()
+--------------+---------+                                                      
|appointment_id|row_count|
+--------------+---------+
+--------------+---------+
'''

#no negative values found
'''
negatives = df.filter(
    (F.col("wait_time_minutes") < 0)
    | (F.col("booking_lead_time_days") < 0)
    | (F.col("duration_minutes") < 0)
)
negatives.show()
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
|appointment_id|patient_id|provider_id|department|appointment_type|scheduled_date|scheduled_time|duration_minutes|booking_lead_time_days|appointment_status|wait_time_minutes|is_telehealth|
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
+--------------+----------+-----------+----------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+
'''

#checking for decimal values. can not convert column to integer because some have decimal values
'''
df.select(
    F.sum(
        (F.col("wait_time_minutes") != F.floor(F.col("wait_time_minutes"))).cast("int")
    ).alias("non_integer_wait_times")
).show()
+----------------------+                                                        
|non_integer_wait_times|
+----------------------+
|              11039817|
+----------------------+
'''

#checks for value type in date and time
'''
df.printSchema()
df.select("scheduled_date", "scheduled_time").show(5)
 |-- scheduled_date: string (nullable = true)
 |-- scheduled_time: string (nullable = true)
'''

#creates new column with time and date, and creating two more columns using that: day_of_week and day_parts  
'''
df = df.withColumn(
    "scheduled_datetime",
    F.to_timestamp(
        F.concat_ws(" ", F.col("scheduled_date"), F.col("scheduled_time")),
        "yyyy-MM-dd HH:mm"
    )
)

df = df.withColumn("day_of_week", F.date_format("scheduled_datetime", "EEEE"))
hour=F.hour("scheduled_datetime")
df = df.withColumn("day_parts", F.when(hour<11, "Early Morning").when(hour<14, "Midday").otherwise("Afternoon"))

print(df.columns)
df.printSchema()
df.limit(5).show(truncate=False)

+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+-------------------+-----------+-------------+
|appointment_id|patient_id|provider_id|department           |appointment_type|scheduled_date|scheduled_time|duration_minutes|booking_lead_time_days|appointment_status|wait_time_minutes|is_telehealth|scheduled_datetime |day_of_week|day_parts    |
+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+-------------------+-----------+-------------+
|APT0000000000 |PT05150920|PROV00270  |radiology            |follow_up       |2024-11-18    |10:00         |60              |1                     |completed         |18.0             |false        |2024-11-18 10:00:00|Monday     |Early Morning|
|APT0000000001 |PT03219314|PROV00906  |physical_therapy     |routine_checkup |2024-03-15    |11:45         |20              |0                     |completed         |5.0              |false        |2024-03-15 11:45:00|Friday     |Midday       |
|APT0000000002 |PT06582092|PROV02764  |obstetrics_gynecology|follow_up       |2024-07-10    |13:30         |30              |94                    |completed         |3.0              |true         |2024-07-10 13:30:00|Wednesday  |Midday       |
|APT0000000003 |PT04363432|PROV01029  |orthopedics          |follow_up       |2024-05-24    |08:00         |30              |30                    |completed         |3.0              |false        |2024-05-24 08:00:00|Friday     |Early Morning|
|APT0000000004 |PT03547313|PROV00067  |cardiology           |new_patient     |2024-10-16    |14:00         |20              |4                     |completed         |37.0             |false        |2024-10-16 14:00:00|Wednesday  |Afternoon    |
+--------------+----------+-----------+---------------------+----------------+--------------+--------------+----------------+----------------------+------------------+-----------------+-------------+-------------------+-----------+-------------+
'''


