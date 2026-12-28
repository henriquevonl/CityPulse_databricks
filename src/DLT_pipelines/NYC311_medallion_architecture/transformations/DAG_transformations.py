from pyspark import pipelines as dp
from pyspark.sql.functions import *

rules = {
    "unique_key_null_rule": "UNIQUE_KEY IS NOT NULL",
    "unique_key_positive_rule": "UNIQUE_KEY > 0",
    "created_date_null_rule": "CREATED_DATE IS NOT NULL"
    }

@dp.table(name = "citypulse_only_databricks.bronze.nyc311_bronze")
def nyc311_bronze():
    df_nyc311_bronze = spark.readStream.format("cloudfiles")\
    .option("cloudFiles.format", "json")\
    .option("cloudFiles.schemaLocation", "/Volumes/citypulse_only_databricks/data_structure/data_structure")\
    .option("checkpointLocation", "/Volumes/citypulse_only_databricks/checkpoint/nyc311_checkpoint")\
    .option("cloudFiles.inferColumnTypes", "true")\
    .load("/Volumes/citypulse_only_databricks/landing_zone/nyc311_landing_zone")\
    .withColumn("date_ingestion", current_timestamp())
    return df_nyc311_bronze


@dp.table(name = "citypulse_only_databricks.bronze.dohmh_bronze")
def dohmh_bronze():
    df_dohmh_bronze = spark.readStream.format("cloudfiles")\
    .option("cloudFiles.format", "json")\
    .option("cloudFiles.schemaLocation", "/Volumes/citypulse_only_databricks/data_structure/dohmh")\
    .option("checkpointLocation", "/Volumes/citypulse_only_databricks/checkpoint/dohmh_checkpoint")\
    .option("cloudFiles.inferColumnTypes", "true")\
    .load("/Volumes/citypulse_only_databricks/landing_zone/dohmh_landing_zone")\
    .withColumn("date_ingestion", current_timestamp())
    return df_dohmh_bronze


@dp.table(name = "nyc311_silver_incident")
@dp.expect_all_or_drop(rules)
def nyc311_silver_incident():
    df_nyc311_silver_inc = spark.readStream.table("citypulse_only_databricks.bronze.nyc311_bronze")
    df_nyc311_silver_inc = df_silver_inc.select(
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
    return df_nyc311_silver_inc


@dp.table(name = "nyc311_silver_complaint")
def silver_complaint():
    df_nyc311_silver_com = spark.readStream.table("citypulse_only_databricks.bronze.nyc311_bronze")
    df_nyc311_silver_com = df_silver_com.select(
                      col("unique_key").cast("int"),
                      col("borough"),
                      col("complaint_type"), 
                      col("descriptor"), 
                      col("descriptor_2"), 
                      col("vehicle_type"), 
                      col("location_type"), 
                      col("open_data_channel_type"),
                      col("latitude").cast("double"),
                      col("longitude").cast("double")
                      )
    return df_nyc311_silver_com


@dp.temporary_view(name = "silver_acs")
def silver_acs():
    df_silver_acs = spark.read.table("citypulse_only_databricks.bronze.acs_bronze")
    df_silver_acs = df_silver_acs.withColumn(
        "borough",
        when(col("county") == "005", "BRONX")
        .when(col("county") == "047", "BROOKLYN")
        .when(col("county") == "061", "MANHATTAN")
        .when(col("county") == "081", "QUEENS")
        .when(col("county") == "085", "STATEN ISLAND")
    )
    df_silver_acs = df_silver_acs.select(
        col("county"),
        col("borough"),
        col("B01003_001E").cast("integer").alias("population")
    )
    return df_silver_acs


@dp.table(name = "silver_dohmh")
def silver_dohmh():
    df_silver_dohmh = spark.readStream.table("citypulse_only_databricks.bronze.dohmh_bronze")
    df_silver_dohmh = df_silver_dohmh.select(
                      col("job_id").cast("string"),
                      col("borough"), 
                      col("inspection_date").cast("timestamp"), 
                      col("inspection_type"), 
                      col("result"), 
                      col("street_name"), 
                      col("house_number").cast("int"),
                      col("latitude").cast("double"),
                      col("longitude").cast("double"),
                      col("date_ingestion")
                      )
    return df_silver_dohmh


@dp.materialized_view(name = "citypulse_only_databricks.gold.nyc311_gold_incident")
def nyc311_gold_incident():
    df_gold_inc = spark.read.table("nyc311_silver_incident")
    df_gold_inc = df_gold_inc.groupBy("borough").agg(count("unique_key").alias("total_incidents"))
    return df_gold_inc


@dp.materialized_view(name = "citypulse_only_databricks.gold.df_gold_complaint")
def nyc311_gold_complaint():
    df_gold_com = spark.read.table("nyc311_silver_complaint")
    df_gold_com = df_gold_com.groupBy("complaint_type").agg(count("unique_key").alias("total_complaints"))
    return df_gold_com

@dp.materialized_view(name = "citypulse_only_databricks.gold.nyc311_gold_complaint_unsanitary")
def nyc311_gold_complaint_unsanitary():
    df_gold_com_unsanitary = spark.read.table("nyc311_silver_complaint")
    df_gold_com_unsanitary = df_gold_com_unsanitary.filter(col("complaint_type") == "Unsanitary Condition")
    df_gold_com_unsanitary = df_gold_com_unsanitary.groupBy("borough").agg(count("unique_key").alias("total_unsanitary_complaints"))
    return df_gold_com_unsanitary


@dp.materialized_view(name = "citypulse_only_databricks.gold.acs_gold")
def gold_acs():
    df_gold_acs = spark.read.table("acs_silver")
    df_gold_acs = df_gold_acs.groupBy("borough").agg(sum("population").alias("Total_Population"))
    return df_gold_acs


@dp.materialized_view(name = "citypulse_only_databricks.gold.dohmh_gold")
def gold_dohmh():
    df_gold_dohmh = spark.read.table("silver_dohmh")
    df_gold_dohmh = df_gold_dohmh.groupBy("borough").agg(count("job_id").alias("Total_Inspections"))
    df_gold_dohmh = df_gold_dohmh.withColumn("borough", upper("borough"))
    return df_gold_dohmh


@dp.materialized_view(name = "citypulse_only_databricks.gold.gold_borough_insights")
def gold_borough_insights():
    df_gold_borough_insights = spark.read.table("citypulse_only_databricks.gold.df_gold_incident").alias("i")

    df_gold_borough_insights = df_gold_borough_insights.join(spark.read.table("citypulse_only_databricks.gold.acs_gold").alias("acs"), on = "borough", how = "left")
    df_gold_borough_insights = df_gold_borough_insights.join(spark.read.table("citypulse_only_databricks.gold.dohmh_gold").alias("dohmh"), on = "borough", how = "left")
    df_gold_borough_insights = df_gold_borough_insights.join(spark.read.table("citypulse_only_databricks.gold.nyc311_gold_complaint_unsanitary").alias("uns"), on = "borough", how = "left")

    df_gold_borough_insights = df_gold_borough_insights.withColumn(
        "incidents_per_pop", col("i.total_incidents")/col("acs.Total_Population")
        )
    df_gold_borough_insights = df_gold_borough_insights.select(
        col("i.borough").alias("Borough"),
        col("dohmh.Total_Inspections"),
        col("uns.Total_Unsanitary_Complaints"),
        col("acs.Total_Population"),
        col("incidents_per_pop").alias("Incedents_Per_Population")
    )
    return df_gold_borough_insights