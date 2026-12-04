# Databricks ETL Pipeline

## Overview
This folder contains the Python implementation of the Fleet & Delivery Performance Analytics ETL pipeline.

## Pipeline Name
Fleet & Delivery Performance Analytics

## Technology
- Databricks
- Python
- Lakeflow Spark Declarative Pipelines
- Auto Loader

## Pipeline Architecture

### Bronze Layer
Ingests raw CSV datasets:
- Drivers
- Vehicles
- Routes
- Deliveries

### Silver Layer
- Data cleaning
- Data validation
- Rejected records separation
- Data transformation

### Gold Layer
Creates four analytics tables:
- gold_delivery_performance
- gold_route_performance
- gold_driver_performance
- gold_vehicle_performance

## Source Code

The main pipeline implementation is available in:

`my_transformation.py`

## Execution Status

The Databricks pipeline was executed successfully.
