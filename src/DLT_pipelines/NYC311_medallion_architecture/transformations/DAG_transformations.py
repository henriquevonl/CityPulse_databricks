from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.table(name = "citypulse_only_databricks.bronze.df_bronze")
def bronze():
    df_bronze = spark.readStream.format("cloudfiles")\
    .option("cloudFiles.format", "json")\
    .option("cloudFiles.schemaLocation", "/Volumes/citypulse_only_databricks/data_structure/data_structure")\
    .option("cloudFiles.inferColumnTypes", "true")\
    .load("/Volumes/citypulse_only_databricks/landing_zone/nyc311_landing_zone")\
    .withColumn("date_ingestion", current_timestamp())
    return df_bronze


@dp.table(name = "df_silver_incident")
def silver_incident():
    df_silver_inc = spark.readStream.table("citypulse_only_databricks.bronze.df_bronze")
    df_silver_inc = df_silver_inc.select(
        col("unique_key").cast("integer"),
        col("agency"),
        col("agency_name"),
        col("police_precinct"),
        col("borough"),
        col("city"),
        col("incident_address"),
        col("resolution_description"),
        col("status"),
        col("created_date").cast("timestamp"),
        col("closed_date").cast("timestamp"),
        col("date_ingestion"))
    return df_silver_inc


@dp.table(name = "df_silver_complaint")
def silver_complaint():
    df_silver_com = spark.readStream.table("citypulse_only_databricks.bronze.df_bronze")
    df_silver_com = df_silver_com.select(
                      col("unique_key").cast("int"),
                      col("complaint_type"), 
                      col("descriptor"), 
                      col("descriptor_2"), 
                      col("vehicle_type"), 
                      col("location_type"), 
                      col("open_data_channel_type"),
                      col("latitude").cast("double"),
                      col("longitude").cast("double")
                      )
    return df_silver_com


@dp.materialized_view(name = "citypulse_only_databricks.gold.df_gold_incident")
def gold_incident():
    df_gold_inc = spark.read.table("df_silver_incident")
    df_gold_inc = df_gold_inc.groupBy("borough").agg(count("unique_key").alias("total_incidents"))
    return df_gold_inc


@dp.materialized_view(name = "citypulse_only_databricks.gold.df_gold_complaint")
def gold_complaint():
    df_gold_com = spark.read.table("df_silver_complaint")
    df_gold_com = df_gold_com.groupBy("complaint_type").agg(count("unique_key").alias("total_complaints"))
    return df_gold_com
