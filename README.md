# Open Energy Market and Smart Energy Meter Data Pipeline

## Project Overview
This project aims to design and implement an end-to-end data engineering pipeline that integrates publicly available electricity market data with simulated smart energy meter telemetry.

The pipeline is designed to support:
 - **Batch and Streaming Data Ingestion:** Collecting electricity market data through scheduled API extraction and ingesting simulated smart energy meter telemetry through event streaming
 - **Data Storage and Lakehouse Architecture:** SPreserving raw source data and organizing it into Bronze, Silver and Gold layers using the Medallion Architecture, thereby enabling reusable datasets and reducing repetitive data preparation.
 - **Data Processing and Transformation:** Cleaning, standardizing, validating and transforming data to improve data quality, consistency and analytical readiness.
 - **Data Integration:** Combining heterogeneous data sources with different formats, temporal resolutions and levels of granularity.
 - **Pipeline Orchestration and Monitoring:** Automating data workflows, managing dependencies, monitoring pipeline execution and implementing error handling and recovery mechanisms to improve reliability.
 - **Data Analytics and Visualization:** Providing analysis-ready datasets and interactive dashboards to support energy market analysis and consumption monitoring.

## Project Status
The project is being developed incrementally across
batch and streaming data engineering workflows.

### Phase 1: Electricity Market Batch Pipeline
- [x] SMARD API exploration
- [x] Historical electricity market data extraction
- [x] Raw JSON data ingestion
- [x] Databricks Lakehouse integration
- [x] Bronze, Silver and Gold layer processing
- [x] Apache Airflow workflow orchestration
- [x] Power BI dashboard development

### Phase 2: Smart Energy Meter Streaming Pipeline
- [ ] Smart energy meter telemetry simulation
- [ ] Apache Kafka producer and consumer integration
- [ ] Spark Structured Streaming
- [ ] Streaming data quality validation
- [ ] Streaming data persistence in Delta tables
- [ ] Household-level consumption analytics

### Phase 3: Pipeline Enhancement
- [ ] Batch and streaming data integration
- [ ] Automated data quality monitoring
- [ ] Pipeline recovery and fault tolerance
- [ ] CI/CD integration
- [ ] Performance optimization

## Business Problem
Energy data is fragmented across dozens of portals. Each source uses different formats (CSV, Excel, JSON), different time resolutions, schemas and access methods (APIs, FTP, manual downloads and web scraping).

Smart energy meters, on the other hand, generate continuous telemetry that must be efficiently ingested, validated, stored and processed for timely analysis.

The lack of standardized and integrated data infrastructure makes it challenging for energy analysts, researchers and organizations to analyze electricity market trends alongside consumption patterns. Furthermore, repetitive manual data preparation increases operational effort and introduces potential inconsistencies.

Consider a researcher or an energy analytics company operating within the German electricity market that seeks to answer the following business questions:

### Electricity Market Analysis
- How does electricity demand vary over time and across different regions?
- What percentage of electricity generation comes from renewable energy sources?
- What is the relationship between renewable energy generation and wholesale electricity prices?
- How does actual electricity demand compare with forecasted demand?
- When do negative wholesale electricity prices occur, and under what market conditions?


## Data Sources
The project integrates two primary data sources:
publicly available electricity market data and
synthetically generated smart energy meter telemetry.

### SMARD Electricity Market Data
SMARD is an electricity market information platform
provided by the German Federal Network Agency
(Bundesnetzagentur).

Historical electricity market data is extracted from
the publicly accessible SMARD chart data endpoints
using Python.

- Source: https://www.smard.de/
- Data format: JSON
- Ingestion type: Batch
- Temporal resolution: Hourly
- Geographic coverage: Germany and selected European markets
- Extraction method: HTTP requests

#### Electricity Market Dataset
| Dataset                              | SMARD Filter ID |
| ------------------------------------ | --------------: |
| Actual electricity consumption       | 410             |
| Forecast electricity consumption     | 411             |
| Solar generation                     | 4068            |
| Onshore wind generation              | 4067            |
| Offshore wind generation             | 1225            |
| Biomass generation                   | 4066            |
| Hydropower generation                | 1226            |
| Other renewable generation           | 1228            |
| Lignite generation                   | 1223            |
| Hard coal generation                 | 4069            |
| Natural gas generation               | 4071            |
| Nuclear generation                   | 1224            |
| Pumped storage                       | 4070            |
| Other conventional generation        | 1227            |
| Germany/Luxembourg wholesale price   | 4169            |
| France wholesale price               | 254             |

### Simulated Smart Energy Meter Data
The streaming component is designed to generate
synthetic smart energy meter telemetry representing
household-level electricity consumption across Germany.

- Source: Python-based smart meter simulator
- Data format: JSON
- Ingestion type: Streaming
- Message broker: Apache Kafka
- Processing engine: Spark Structured Streaming
- Geographic coverage: Simulated households across Germany
- Status: Planned / Under development

## Technology Stack
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?logo=apacheairflow&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-F2C811?logo=powerbi&logoColor=black)

## System Architecture



## Data Pipeline Design


## Data Modelling


## Data Quality




## Project structure



## Installation and Setup


## Scope and Limitations
- The electricity market pipeline primarily focuses
  on the German electricity market, with selected
  European market comparisons.

- The batch pipeline currently focuses on hourly
  electricity market data.

- Data availability depends on the upstream SMARD
  data source.

- The SMARD chart data endpoints may change,
  requiring adjustments to the ingestion logic.

- Smart energy meter telemetry is synthetic and
  does not represent actual household measurements.

- Simulated household consumption cannot be
  considered representative of Germany's total
  electricity consumption.

- The streaming pipeline is currently under development.

- The project is intended as a data engineering
  portfolio and learning project rather than a
  production-certified energy management platform.

## Future Improvements


## Sources and References

### Electricity Market Data

- [SMARD Electricity Market Platform](https://www.smard.de/)
- [Bundesnetzagentur](https://www.bundesnetzagentur.de/)

### SMARD API References

- [SMARD API Documentation](https://smard.api.bund.dev/)
- [Community-maintained SMARD API Reference](https://github.com/bundesAPI/smard-api)
- [Grid Stress - Data Collection](https://github.com/fruchtgummikauer/grid-stress/wiki/Data-Collection)

### Technical Documentation

- [Python](https://docs.python.org/3/)
- [Databricks](https://docs.databricks.com/)
- [Apache Spark](https://spark.apache.org/docs/latest/)
- [Delta Lake](https://docs.delta.io/)
- [Apache Airflow](https://airflow.apache.org/docs/)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Microsoft Power BI](https://learn.microsoft.com/en-us/power-bi/)