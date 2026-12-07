from pyspark.sql import SparkSession, functions as f 
from pathlib import Path
from pyspark.sql.types import StructType, StructField,IntegerType, TimestampType,StringType, DoubleType, LongType
from pathlib import Path
import logging




CONNECTEUR =  Path("/home/ilyes/energie_meteo_pipeline/lib/gcs-connector-4.0.4-shaded.jar")
BUCKET_NAME = 'energie-meteo-510513'

