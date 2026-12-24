# Databricks notebook source
from pyspark.sql import functions as F

LANDING = "/Volumes/workspace/retail_bronze/landing"
CHECKPOINTS = "/Volumes/workspace/retail_bronze/checkpoints"

def ingest(entity):
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/bronze_{entity}/schema")
        .option("header", "true")
        .load(f"{LANDING}/{entity}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_{entity}")
        .trigger(availableNow=True)
        .toTable(f"workspace.retail_bronze.{entity}")
        .awaitTermination())

for entity in ["customers", "products", "orders"]:
    ingest(entity)

# COMMAND ----------

for t in ["customers", "products", "orders"]:
    print(t, spark.table(f"workspace.retail_bronze.{t}").count())