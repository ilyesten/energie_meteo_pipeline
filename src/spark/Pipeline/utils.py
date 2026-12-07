from pyspark.sql import SparkSession, functions as f 
import logging
from config import CONNECTEUR 




def configurer_spark():
    spark = SparkSession.builder.master('local[*]').appName('gcs').config('spark.jars',str(CONNECTEUR)).config('spark.hadoop.fs.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem')\
    .config('spark.hadoop.fs.AbstractFileSystem.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS').config('spark.hadoop.fs.gs.auth.type',"APPLICATION_DEFAULT")\
    .config("spark.sql.session.timeZone","UTC").config('spark.sql.sources.partitionOverwriteMode','dynamic').getOrCreate()
    return spark
