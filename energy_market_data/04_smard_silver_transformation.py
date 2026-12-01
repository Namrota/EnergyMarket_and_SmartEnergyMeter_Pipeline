# Databricks notebook source
import sys
import importlib
import os
workspace_path = "/Workspace/energy_market_data"

if workspace_path not in sys.path:
    sys.path.insert(0, workspace_path)

importlib.invalidate_caches()

import smard_config as cfg

from pyspark.sql import functions as F

# COMMAND ----------

print(cfg.__file__)
print(cfg.BRONZE_TABLE)
print(cfg.DATASET_GROUPS.keys())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read the Bronze delta table

# COMMAND ----------


bronze_df= spark.table(cfg.BRONZE_TABLE)
print("Bronze records:", bronze_df.count())
bronze_df.printSchema()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Extracting the raw payload
# MAGIC
# MAGIC Convert the unstructured JSON string stored in `raw_payload`into a structured Spark column to access the measurements with their timestamps.

# COMMAND ----------



parsed_df = bronze_df.withColumn(
    "parsed_data",
    F.from_json(
        F.col("raw_payload"),
        cfg.SMARD_SCHEMA,
        {"mode": "FAILFAST"}
    )
)

parsed_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC Accessing individual nested fields using dot notation.

# COMMAND ----------

display(
    parsed_df.select(
        "dataset_name",
        F.col("parsed_data.meta_data.created").alias("created"),
        F.col("parsed_data.meta_data.version").alias("version"),
        F.col("parsed_data.series").alias("series")
    ).limit(5)
)


# COMMAND ----------

# MAGIC %md
# MAGIC Extract first row of payload from each dataset files 

# COMMAND ----------

display(
    parsed_df.select(
        "dataset_name",
        F.col("parsed_data.series")[0][0]
        .cast("long")
        .alias("first_timestamp"),
        F.col("parsed_data.series")[0][1]
        .alias("first_measurement")
        ).limit(5)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Verify that every observation contains `timestamp`, `measurement`

# COMMAND ----------

invalid_series = parsed_df.filter(

    F.col("parsed_data.series").isNull() |

    (F.size("parsed_data.series") == 0) |

    # F.expr() allows to write expressions in SQL syntax  and returns a Spark Column object
    # x -> lambda function that takes a single argument x and returns a boolean value
    # In this case x represents the outer series array
    # get(x,0) returns the first element of the inner array, in this it is the timestamp
    # size(x) returns the length of the inner array

    F.expr("""
        exists(
            parsed_data.series,
            x -> x IS NULL
                 OR size(x) != 2
                 OR get(x, 0) IS NULL
        )
    """)
)

invalid_count = invalid_series.count()

print("Invalid series:", invalid_count)

if invalid_count > 0:
    display(
        invalid_series.select(
            "dataset_name",
            "source_file_name"
        )
    )
    raise ValueError("Invalid measurement structure.")

# COMMAND ----------

# MAGIC %md
# MAGIC Verifying if the raw_payload extracted has missing timestamps or incorrectly structured observations.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Flatten the measurements using explode()

# COMMAND ----------

measurements_df = (

    parsed_df.select(

        "filter_id",
        "dataset_name",
        "region",
        "resolution",
        "source_file_path",
        "source_file_name",
        "chunk_timestamp",

        F.col("parsed_data.meta_data.created")
        .alias("source_created_ms"),

        F.col("parsed_data.meta_data.version")
        .alias("source_version"),

        F.explode(
            F.col("parsed_data.series")
        ).alias("observation")
    )

)

display(measurements_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC **Result:** explode() function generates a new row for every element of an array. The other selected columns are repeated for each resulting row

# COMMAND ----------

measurements_df = (

    measurements_df

    .withColumn(
        "timestamp_ms",
        F.col("observation")[0].cast("long")
    )

    .withColumn(
        "measurement_value",
        F.col("observation")[1]
    )

    .drop("observation")

)

display(measurements_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Each `observation` still had two elements in it, now we have split those elements into two new columns `timestamp_ms` and `measurement_value`, dropping the column `observation`, since ths is now redundant

# COMMAND ----------


# timestamp_millis(): creates a timestamp from a long value in milliseconds
# from_utc_timestamp(): converts a timestamp from a given timezone to UTC in our case Europe/Berlin
# to_date(): extracts the date part of a timestamp
# hour(): extracts the hour part of a timestamp
# current_timestamp(): returns the current timestamp

spark.conf.set("spark.sql.session.timeZone", "UTC")

TIMEZONE = "Europe/Berlin"

measurements_df = (

    measurements_df

    .withColumn(
        "timestamp_utc",
        F.timestamp_millis("timestamp_ms")
    )

    .withColumn(
        "date_local",
        F.to_date(
            F.from_utc_timestamp(
                "timestamp_utc",
                TIMEZONE
            )
        )
    )

    .withColumn(
        "hour_local",
        F.hour(
            F.from_utc_timestamp(
                "timestamp_utc",
                cfg.TIMEZONE
            )
        )
    )

    .withColumn(
        "processed_at",
        F.current_timestamp()
    )

)

display(
    measurements_df.select(
        "dataset_name",
        "timestamp_ms",
        "timestamp_utc",
        "date_local",
        "hour_local",
        "measurement_value"
    ).limit(10)
)

# COMMAND ----------

print(os.listdir(workspace_path))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Adding a data quality status column for missing or inavlid values

# COMMAND ----------

measurements_df = measurements_df.withColumn(

    "quality_status",

    F.when(
        F.col("measurement_value").isNull(),
        "MISSING_VALUE"
    )

    .when(
        F.isnan("measurement_value"),
        "NAN_VALUE"
    )

    .when(
        F.col("measurement_value").isin(
            float("inf"),
            float("-inf")
        ),
        "INFINITE_VALUE"
    )

    .otherwise("PRESENT")
)



# COMMAND ----------

display(
    measurements_df.groupBy("quality_status").count()
)

# COMMAND ----------


display(
    measurements_df
    .filter(
        F.col("quality_status")== "MISSING_VALUE"
    )
    .groupBy("filter_id", "dataset_name")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC As can be observed:
# MAGIC - electricity_generation_nuclear_energy contributes tot he highest missing values, since Germany has discontinued use of nuclear energy since `April 15, 2023`.
# MAGIC - electricity_generation from all the sources has 10 missing values
# MAGIC - `market_price` for all the countries other than `Italy` has 24 missing rows
# MAGIC - `actaul_electricity_consumption` has 13 rows missing, whereas `residual_load` has 10 rows missing
# MAGIC
# MAGIC The `MISSING_VALUES`could be caused due to `potential data unavailability for an entire day`, or the `potential publication delay`. 
# MAGIC
# MAGIC This leads to an understanding that the missing values are not randomly distributed rather there is a temporal pattern in it.
# MAGIC
# MAGIC **Testing this hypothesis next.**
# MAGIC

# COMMAND ----------

missing_temporal_profile = (

    measurements_df

    .filter(
        F.col("quality_status") == "MISSING_VALUE"
    )

    .groupBy("dataset_name", "date_local")

    .agg(
        F.count("*").alias("missing_count"),

        F.min("timestamp_utc").alias("first_missing"),

        F.max("timestamp_utc").alias("last_missing")
    )

    .orderBy("dataset_name", "date_local")
)

display(missing_temporal_profile)

# COMMAND ----------

# MAGIC %md
# MAGIC As can be observed, for `actual_electricity_consumption` with 13 missing values, `electricity_generation` from all the sources and `pumped_storage_electrcity_consumption` all with missing 10 values, are for a particular date `2026-11-29` usually between 10:00:00 and 22:00:00
# MAGIC
# MAGIC `market_prices` are missing for  the date of 2026-11-21 
# MAGIC
# MAGIC

# COMMAND ----------

configured_datasets = [
    dataset
    for datasets in cfg.DATASET_GROUPS.values()
    for dataset in datasets
]

print("Configured Datasets: ", configured_datasets)

actual_datasets = {
    row["dataset_name"]
    for row in measurements_df.select(
        "dataset_name"
    ).distinct().collect()
}

print("\nActual datasets: ", actual_datasets)
# Check overlapping classifications

if len(configured_datasets) != len(set(configured_datasets)):
    raise ValueError("Overlapping dataset classifications.")

# Check missing or unexpected datasets

if actual_datasets != set(configured_datasets):
    raise ValueError("Dataset classification mismatch.")

print("\nAll datasets classified successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Electricity Consumption

# COMMAND ----------


consumption_df = (

    measurements_df

    .filter(
        F.col("dataset_name").isin(
            cfg.DATASET_GROUPS["electricity_consumption"]
        )
    )

    .withColumn(
        "demand_type",

        F.when(F.col("filter_id") == "410", "Actual")
        .when(F.col("filter_id") == "411", "Forecast")
        .when(F.col("filter_id") == "4359", "Residual Load")
    )

    .withColumnRenamed(
        "measurement_value",
        "demand_mwh"
    )
)

display(consumption_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Renewable Energy

# COMMAND ----------

renewables_df = (

    measurements_df

    .filter(
        F.col("dataset_name").isin(
            cfg.DATASET_GROUPS[
                "electricity_generation_renewables"
            ]
        )
    )

    .withColumn(
        "energy_source",
        F.regexp_replace(
            "dataset_name",
            "^electricity_generation_",
            ""
        )
    )

    .withColumn(
        "energy_category",
        F.lit("Renewable")
    )

    .withColumnRenamed(
        "measurement_value",
        "generation_mwh"
    )
)

display(renewables_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Non-renewable energy

# COMMAND ----------

non_renewables_df = (

    measurements_df

    .filter(
        F.col("dataset_name").isin(
            cfg.DATASET_GROUPS[
                "electricity_generation_non_renewables"
            ]
        )
    )

    .withColumn(
        "energy_source",
        F.regexp_replace(
            "dataset_name",
            "^electricity_generation_",
            ""
        )
    )

    .withColumn(
        "energy_category",
        F.lit("Non-Renewable")
    )

    .withColumnRenamed(
        "measurement_value",
        "generation_mwh"
    )
)

display(non_renewables_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Electricity storage

# COMMAND ----------

storage_df = (

    measurements_df

    .filter(
        F.col("dataset_name").isin(
            cfg.DATASET_GROUPS["electricity_storage"]
        )
    )

    .withColumn(
        "storage_type",
        F.lit("Pumped Storage")
    )

    .withColumn(
        "storage_operation",

        F.when(
            F.col("filter_id") == "4387",
            "Consumption"
        )

        .when(
            F.col("filter_id") == "4070",
            "Generation"
        )
    )

    .withColumnRenamed(
        "measurement_value",
        "energy_mwh"
    )
)

display(storage_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC #### Electricity wholesale market prices

# COMMAND ----------

market_prices_df = (

    measurements_df

    .filter(
        F.col("dataset_name").isin(
            cfg.DATASET_GROUPS["market_prices"]
        )
    )

    .withColumn(
        "market_zone",

        F.when(F.col("filter_id") == "254", "France")
        .when(F.col("filter_id") == "255", "Italy North")
        .when(F.col("filter_id") == "4169", "Germany/Luxembourg")
        .when(F.col("filter_id") == "256", "Netherlands")
    )

    .withColumnRenamed(
        "measurement_value",
        "price_eur_mwh"
    )
)

display(market_prices_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC Before proceeding verifying the uniqueness of the dataset

# COMMAND ----------

duplicates_df = (

    measurements_df

    .groupBy(
        "filter_id",
        "region",
        "resolution",
        "timestamp_ms"
    )

    .count()

    .filter(F.col("count") > 1)
)

duplicate_count = duplicates_df.count()

if duplicate_count > 0:
    display(duplicates_df)
    raise ValueError("Duplicate measurement keys detected.")

print("Measurement uniqueness validation passed!")

# COMMAND ----------

# Create a dictionary for Silver DataFrames:
SILVER_DATAFRAMES = {

    "electricity_consumption":
        consumption_df,

    "electricity_generation_renewables":
        renewables_df,

    "electricity_generation_non_renewables":
        non_renewables_df,

    "electricity_storage":
        storage_df,

    "market_prices":
        market_prices_df

}

# COMMAND ----------

for table_name, dataframe in SILVER_DATAFRAMES.items():

    print(table_name)

    display(
        dataframe.groupBy("quality_status").count()
    )

# COMMAND ----------

for table_name, dataframe in SILVER_DATAFRAMES.items():

    target_table = f"{cfg.SILVER_SCHEMA}.{table_name}"

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print("Silver table created:", target_table)

# COMMAND ----------

# MAGIC %md
# MAGIC **Calculate expected total data from Bronze.**

# COMMAND ----------

expected_observations = (

    parsed_df

    .agg(
        F.sum(
            F.size("parsed_data.series")
        ).alias("total")
    )

    .first()["total"]
)

print("Expected observations:", expected_observations)

# COMMAND ----------

persisted_total = 0

for table_name, dataframe in SILVER_DATAFRAMES.items():

    target_table = f"{cfg.SILVER_SCHEMA}.{table_name}"

    expected_count = dataframe.count()

    persisted_count = spark.table(target_table).count()

    print("Table:", target_table)
    print("\nExpected records:", expected_count)
    print("\nPersisted records:", persisted_count)

    if expected_count != persisted_count:
        raise ValueError(f"Reconciliation failed for {target_table}")

    persisted_total += persisted_count

    print("Validation passed!\n")

if persisted_total != expected_observations:
    raise ValueError("Total observation reconciliation failed.")

print("Total persisted observations:", persisted_total)

# COMMAND ----------

# MAGIC %md
# MAGIC End-to-end record verfied from Bronze to Silver layer 

# COMMAND ----------

total_missing = 0

for table_name in SILVER_DATAFRAMES:

    target_table = f"{cfg.SILVER_SCHEMA}.{table_name}"

    missing_count = (
        spark.table(target_table)
        .filter(F.col("quality_status") == "MISSING_VALUE")
        .count()
    )

    total_missing += missing_count

    print(table_name, ":", missing_count)

print("Total missing measurements:", total_missing)

# COMMAND ----------

#dbutils.library.restartPython()

# COMMAND ----------

