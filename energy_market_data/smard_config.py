# Unity Catalog configuration

CATALOG = "energy_market"

RAW_SCHEMA = f"{CATALOG}.raw"
BRONZE_SCHEMA = f"{CATALOG}.bronze"
SILVER_SCHEMA = f"{CATALOG}.silver"
GOLD_SCHEMA = f"{CATALOG}.gold"

# Storage configuration

RAW_PATH = f"/Volumes/{CATALOG}/raw/smard_files/DE"

BRONZE_TABLE = f"{BRONZE_SCHEMA}.smard_raw"

# Temporal configuration

TIMEZONE = "Europe/Berlin"

START_DATE = "2021-12-27"
END_DATE = "2026-11-27"

# SMARD JSON schema

# Instead of allowing Speark to automatically infer the data types, we manually define the schema

# STRUCT is a complex data type that contains multiple fields with different data types
# BIGINT to store the timestamp in milliseconds
# ARRAY is a list of values, each value is a double
# F.from_json(column, schema, options) -> parses JSON formatted string column into a structured Spark column with the given schema
# mode = FAILFAST: if the JSON is malformed, the parser will throw an exception

SMARD_SCHEMA = """
    meta_data STRUCT<created: BIGINT, version: BIGINT>,
    series ARRAY<ARRAY<DOUBLE>>
"""

# Dataset classification

DATASET_GROUPS = {

    "electricity_consumption": [
        "actual_electricity_consumption",
        "forecasted_electricity_consumption",
        "electricity_residual_load"
    ],

    "electricity_generation_renewables": [
        "electricity_generation_biomass",
        "electricity_generation_onshore_wind",
        "electricity_generation_photovoltaics",
        "electricity_generation_offshore_wind",
        "electricity_generation_hydropower",
        "electricity_generation_other_renewables"
    ],

    "electricity_generation_non_renewables": [
        "electricity_generation_lignite",
        "electricity_generation_hard_coal",
        "electricity_generation_natural_gas",
        "electricity_generation_nuclear_energy",
        "electricity_generation_other_conventional"
    ],

    "electricity_storage": [
        "pumped_storage_electricity_consumption",
        "electricity_generation_pumped_storage"
    ],

    "market_prices": [
        "market_price_france",
        "market_price_italy_north",
        "market_price_germany_luxembourg",
        "market_price_netherlands"
    ]
}

