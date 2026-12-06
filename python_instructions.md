# Technical Implementation

The python script submission.py is a technical proof of concept implementation of a Spark data processing pipeline using PySpark.

The script pulls the first 1,000 rows directly from the dataset, then performs transformations and actions to standardize and clean the data, as described in the script's code comments.

The cleaned data is not currently output, as PySpark requires extensive setup for this functionality including installation of Hadoop.

However, the script does output a data subset that calculates sums of number of appointments by day of the week in CSV format, which will be written to the same directory the python script is in.

## System requirements:
Java (JDK17 or newer)
Python (Version 3.14)
Stable internet connection

## Preparation
Before running the submission.py file, please run the following commands:
```
python -m venv venv
source venv/bin/activate # Or Windows equivalent
python -m pip install huggingface_hub pyspark pyspark_huggingface pandas
```

## Running the Script
`python submission.py`
