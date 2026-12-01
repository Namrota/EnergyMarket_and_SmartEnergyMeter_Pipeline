# Databricks notebook source
# MAGIC %md
# MAGIC ### 1. Explore contents of the raw storage path:

# COMMAND ----------

RAW_PATH= "/Volumes/energy_market/raw/smard_files/DE"
display(dbutils.fs.ls(RAW_PATH))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Read a single JSON file

# COMMAND ----------

file_path = (
    f"{RAW_PATH}/actual_electricity_consumption/"
    "410_DE_hour_1640559600000.json"
)

df = (
    spark.read
    .option("multiLine", "true")
    .json(file_path)
)

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3. Examining the schema

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC 4. Count the rows

# COMMAND ----------

print("Number of rows:", df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC **Observations:**
# MAGIC     Spark has read the complete top-level JSON object as one DataFrame row. The individual measurements are still nested inside the series column.
# MAGIC
# MAGIC ### 5. Reading raw JSON using the `binary file` data source.

# COMMAND ----------

raw_df = (
    spark.read
    .format("binaryFile")
    .load(file_path)
)

raw_df.printSchema()

display(raw_df)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Why read the raw file as a binary file data source in Bronze layer?
# MAGIC 1. Avoid premature schema interpretation
# MAGIC 2. Imagine if in future the API rsponse for SAMRD changes, if we ingest the JSON as raw bytes, Bronze layer would not depend on thse fields having a particular structure. This can later be adapted in Silver layer. This helps decouple data ingestion layer.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Counting nested observations

# COMMAND ----------

from pyspark.sql import functions as F
display(
    df.select(
        F.size(F.col("series")).alias("number_of_observations")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC 168 observations matches to that extracted from the soure.
# MAGIC

# COMMAND ----------

