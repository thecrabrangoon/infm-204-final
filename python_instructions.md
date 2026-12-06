# Technical Implementation

The python script submission.py is a technical proof of concept implementation of a Spark data processing pipeline using PySpark.

The script pulls the first 1,000 rows directly from the dataset, then performs transformations and actions to standardize and clean the data, as described in the script's code comments.

## System requirements:
Java (JDK17 or newer)
Python (Version 3.14)
Stable internet connection

## Preparation
Before running the submission.py file, please run the following commands:
```
python -m venv venv
source venv/bin/activate # Or Windows equivalent
python -m pip install pyspark pyspark_huggingface pandas
```

## Running the Script
`python submission.py`
