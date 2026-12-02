# Databricks notebook source
from pyspark.sql import functions as F

RAW_PATH = "/Volumes/energy_market/raw/smard_files/DE"

BRONZE_TABLE = "energy_market.bronze.smard_raw"

#EXPECTED_FILE_COUNT = 4993

# COMMAND ----------

# MAGIC %md
# MAGIC #### Dynamic total files calculation:

# COMMAND ----------

RAW_PATH = "/Volumes/energy_market/raw/smard_files/DE"

dataset_directories = [
    item.path
    for item in dbutils.fs.ls(RAW_PATH)
    if item.isDir()
]

# Validate expected number of datasets
if len(dataset_directories) != 20:
    raise ValueError(
        "Unexpected number of SMARD datasets"
    )

EXPECTED_FILE_COUNT = 0

for dataset_dir in dataset_directories:

    json_files = [
        item
        for item in dbutils.fs.ls(dataset_dir)
        if not item.isDir()
        and item.name.endswith(".json")
    ]

    if not json_files:
        raise ValueError(
            f"No JSON files found in {dataset_dir}"
        )

    EXPECTED_FILE_COUNT += len(json_files)

print("Expected datasets:", len(dataset_directories))
print("Expected file count:", EXPECTED_FILE_COUNT)

# COMMAND ----------


# read all the files recursively
raw_df = (
    spark.read
    .format("binaryFile")
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.json")
    .load(RAW_PATH)
)

raw_df.printSchema()

# COMMAND ----------

file_count = raw_df.count()

print("Expected files:", EXPECTED_FILE_COUNT)
print("Discovered files:", file_count)

if file_count != EXPECTED_FILE_COUNT:
    raise ValueError(
        f"File count mismatch. "
        f"Expected: {EXPECTED_FILE_COUNT}, "
        f"Found: {file_count}"
    )

print("File count validation passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Data Profiling
# MAGIC
# MAGIC Bulk metadata profiling to understand the charecteristics of the source files without parsing.

# COMMAND ----------

file_size_profile = raw_df.agg(
    F.count("*").alias("total_files"),
    F.sum("length").alias("total_size_bytes"),
    F.min("length").alias("minimum_file_size"),
    F.max("length").alias("maximum_file_size"),
    F.round(
        F.avg("length"), 2
    ).alias("average_file_size")
)

display(file_size_profile)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Identify empty files
# MAGIC filter(): select files whose metadata reports a size of 0 bytes

# COMMAND ----------

empty_files = raw_df.filter(
    F.col("length") == 0 
)

empty_file_count = empty_files.count()

print("Number of empty files:", empty_file_count)

if empty_file_count > 0:
    display(empty_files.select("path", "length"))
    raise ValueError("Empty source files detected.")

print("Empty file validation passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enriching the metadata and prepare the DataFrame for Bronze Delta table
# MAGIC
# MAGIC ### 1. Standardize source metadata column names

# COMMAND ----------

metadata_df = raw_df.select(
    F.col("path").alias("source_file_path"),
    F.col("modificationTime").alias("file_modified_at"),
    F.col("length").alias("file_size_bytes"),
    F.col("content")
)

metadata_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2. Extract the source filename and dataset name

# COMMAND ----------

metadata_df = (
    metadata_df

    .withColumn(
        "source_file_name",
        F.regexp_extract(
            F.col("source_file_path"),
            r"([^/]+)$",
            1
        )
    )

    .withColumn(
        "dataset_name",
        F.regexp_extract(
            F.col("source_file_path"),
            r"/DE/([^/]+)/[^/]+$",
            1
        )
    )
)

display(
    metadata_df.select(
        "source_file_path",
        "source_file_name",
        "dataset_name"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extract information fromt he filename

# COMMAND ----------

FILE_PATTERN = r"^(\d+)_(DE)_(hour)_(\d{13})\.json$"

metadata_df = (
    metadata_df

    .withColumn(
        "filter_id",
        F.regexp_extract("source_file_name", FILE_PATTERN, 1)
    )

    .withColumn(
        "region",
        F.regexp_extract("source_file_name", FILE_PATTERN, 2)
    )

    .withColumn(
        "resolution",
        F.regexp_extract("source_file_name", FILE_PATTERN, 3)
    )

    .withColumn(
        "chunk_timestamp",
        F.regexp_extract("source_file_name", FILE_PATTERN, 4)
    )
)

display(
    metadata_df.select(
        "source_file_name",
        "dataset_name",
        "filter_id",
        "region",
        "resolution",
        "chunk_timestamp"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4. Validate that the extracted information is availble from all files

# COMMAND ----------

invalid_metadata_df = metadata_df.filter(

    (F.col("source_file_name") == "") |

    (F.col("dataset_name") == "") |

    (F.col("filter_id") == "") |

    (F.col("region") == "") |

    (F.col("resolution") == "") |

    (F.col("chunk_timestamp") == "")

)

invalid_count = invalid_metadata_df.count()

print("Invalid metadata records:", invalid_count)

if invalid_count > 0:

    display(
        invalid_metadata_df.select(
            "source_file_path",
            "source_file_name",
            "dataset_name"
        )
    )

    raise ValueError("Invalid source metadata detected.")

print("Metadata validation passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5. Convert the timestamp in the metadata to the correct data type

# COMMAND ----------

# extracted metadata columns are strings because regexp_extract() returns string values
metadata_df = metadata_df.withColumn(
    "chunk_timestamp",
    F.col("chunk_timestamp").cast("long")
)

metadata_df.printSchema()

# COMMAND ----------

bronze_df = (
    metadata_df

    .withColumn(
        "source_system",
        F.lit("SMARD") #F.lit() creates literal column expression, that isa ssignt he value SMARD to every row
    )

    .withColumn(
        "raw_payload",
        F.decode(F.col("content"), "UTF-8") # converts the binary JSON content to a readbale string
    )

    .withColumn(
        "ingested_at",
        F.current_timestamp() # generates the current timestamp at query evaluation time.
    )
)

# COMMAND ----------

bronze_df = bronze_df.select(

    "source_system",
    "filter_id",
    "dataset_name",
    "region",
    "resolution",
    "chunk_timestamp",
    "source_file_name",
    "source_file_path",
    "file_size_bytes",
    "file_modified_at",
    "raw_payload",
    "ingested_at"

)

bronze_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC **Observation:**
# MAGIC
# MAGIC Spark uses lazy evaluation, so current_timestamp() in our DataFrame is evaluated when a query executes, rather than necessarily when we define the DataFrame.
# MAGIC
# MAGIC When the Bronze table persist, the evaluated ingestion timestamp will be stored with the record.

# COMMAND ----------

display(
    bronze_df.drop("raw_payload").limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Profiling the data by dataset

# COMMAND ----------

dataset_profile = (

    bronze_df

    .groupBy("filter_id", "dataset_name")

    .agg(

        F.count("*").alias("file_count"),

        F.sum("file_size_bytes").alias("total_size_bytes"),

        F.min("chunk_timestamp").alias("first_chunk"),

        F.max("chunk_timestamp").alias("last_chunk")

    )

    .orderBy("dataset_name")

)

display(dataset_profile)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Bronze record counts and uniqueness

# COMMAND ----------

bronze_validation = bronze_df.agg(

    F.count("*").alias("total_records"),

    F.countDistinct("source_file_path").alias("unique_files"),

    F.countDistinct("dataset_name").alias("unique_datasets"),

    F.countDistinct("filter_id").alias("unique_filters")

)

display(bronze_validation)

# COMMAND ----------

result = bronze_validation.first() 
#.first() method retrieves the first row of a DataFrame and returns it as a PySpark Row object.

if (
    result["total_records"] != EXPECTED_FILE_COUNT
    or result["unique_files"] != EXPECTED_FILE_COUNT
    or result["unique_datasets"] != 20
    or result["unique_filters"] != 20
):
    raise ValueError("Bronze record validation failed.")

print("Bronze record validation passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Exploration

# COMMAND ----------

display(bronze_df.select("dataset_name","raw_payload").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extract source metadata and series

# COMMAND ----------

display(
    bronze_df.select(

        "dataset_name",
        "source_file_name",
        # extract the first timestamp and value from the series
        F.get_json_object(
            "raw_payload", "$.series[0][0]"
        ).cast("long").alias("first_timestamp"),

        F.get_json_object(
            "raw_payload", "$.series[0][1]"
        ).cast("double").alias("first_value")

    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Get the total records across the all the files

# COMMAND ----------

observation_profile = bronze_df.select(

    "filter_id",
    "dataset_name",
    "source_file_name",
    # json_array_length() returns the number of elements in the outermost JSON array
    F.json_array_length(
        F.get_json_object("raw_payload", "$.series")
    ).alias("observation_count")

)

display(observation_profile.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Identify if the payloads are missing

# COMMAND ----------

invalid_payloads = observation_profile.filter(

    (F.col("observation_count").isNull()) |

    (F.col("observation_count") == 0)

)

invalid_payload_count = invalid_payloads.count()

print("Invalid or empty series:", invalid_payload_count)

if invalid_payload_count > 0:
    display(invalid_payloads)
    raise ValueError("Invalid source payloads detected.")

print("Basic payload validation passed!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Verify if the Bronze delta table is created

# COMMAND ----------

display(
    spark.table(BRONZE_TABLE)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create a temporary source view

# COMMAND ----------

bronze_df.createOrReplaceTempView(
    "smard_bronze_source"
)

# COMMAND ----------

merge_result = spark.sql(f"""

    MERGE INTO {BRONZE_TABLE} AS target

    USING smard_bronze_source AS source
    
    ON target.source_file_path = source.source_file_path

    WHEN MATCHED
        AND NOT (target.raw_payload <=> source.raw_payload)
    THEN
        UPDATE SET *

    WHEN NOT MATCHED THEN
        INSERT *

""")

display(merge_result)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Validation

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM energy_market.bronze.smard_raw;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     source_file_path,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM energy_market.bronze.smard_raw
# MAGIC GROUP BY source_file_path
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %md
# MAGIC DESCRIBE HISTORY is a Delta Lake command that allows us to inspect the transaction history of a Delta table.
# MAGIC
# MAGIC It tells us what operations were performed on the table, when they occurred, who performed them and how the data was affected.
# MAGIC
# MAGIC In our project, we are using it to verify that incremental loading has not only inserted the 19 new records but also updated the 14 existing records.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY energy_market.bronze.smard_raw
# MAGIC LIMIT 1;