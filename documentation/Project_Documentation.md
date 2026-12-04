# Fleet & Delivery Performance Analytics
## Project Documentation

### 1. Introduction

Fleet & Delivery Performance Analytics is an end-to-end Data Engineering project developed using Databricks. The project analyzes logistics operations and evaluates delivery performance, route efficiency, driver productivity, and vehicle utilization.

The solution uses Lakeflow Spark Declarative Pipelines and Medallion Architecture to transform raw logistics data into analytics-ready datasets.

### 2. Project Objectives

- Build an end-to-end ETL pipeline.
- Ingest multiple logistics datasets.
- Implement Bronze, Silver, and Gold layers.
- Clean and validate data.
- Analyze delivery delays and performance.
- Build an interactive AI/BI dashboard.
- Automate pipeline execution using Databricks Workflows.

### 3. Tools and Technologies

| Technology | Purpose |
|---|---|
| Databricks | Data engineering platform |
| Python | Data transformation |
| SQL | Data validation and analysis |
| Lakeflow Spark Declarative Pipelines | ETL pipeline |
| AI/BI Dashboard | Business visualization |
| GitHub | Project version control |

### 4. Dataset Description

Four synthetic datasets were used:

1. Drivers – Driver details and information.
2. Vehicles – Vehicle and fleet details.
3. Routes – Route information and distances.
4. Deliveries – Delivery transactions and performance details.

**Dataset period:** January 2026 to June 2026.

### 5. Data Architecture

The project follows Medallion Architecture.

![Fleet & Delivery Performance Architecture](Architecture_Diagram.png)

#### Bronze Layer
- Ingested raw CSV files.
- Created Bronze tables.
- Used Auto Loader for file ingestion.

#### Silver Layer
- Cleaned and transformed data.
- Applied data quality checks.
- Separated rejected records.
- Prepared validated datasets.

#### Gold Layer
Created four analytical tables:

- `gold_delivery_performance`
- `gold_route_performance`
- `gold_driver_performance`
- `gold_vehicle_performance`

### 6. Data Processing Results

| Dataset | Bronze Records | Silver Records |
|---|---:|---:|
| Drivers | 47 | 37 |
| Vehicles | 38 | 29 |
| Routes | 25 | 21 |
| Deliveries | 4,440 | 4,291 |

The Silver layer contains validated records after applying data quality rules.

### 7. Gold Layer Analysis

The following analytical tables were created:

**Delivery Performance:** Delivery status, late deliveries, on-time deliveries, and delay metrics.

**Route Performance:** Route-level delivery and on-time performance.

**Driver Performance:** Driver-level delivery efficiency and performance.

**Vehicle Performance:** Vehicle-level delivery and fleet utilization metrics.

### 8. Key Business Results

| KPI | Result |
|---|---:|
| Total Deliveries | 4,291 |
| Delivered | 4,154 |
| Late Deliveries | 1,045 |
| On-Time Deliveries | 3,109 |
| On-Time Rate | 74.8% |
| Average Delay | 231.3 minutes |
| Total Routes | 24 |
| Total Drivers | 40 |
| Total Vehicles | 32 |

### 9. Dashboard Development

A Databricks AI/BI Dashboard was developed with three pages:

**Delivery Overview**
- Total Deliveries
- On-Time Rate
- Late Deliveries
- Average Delay

**Routes & Drivers**
- Total Routes
- Route On-Time Performance
- Total Drivers
- Drivers Below 70% On-Time Rate

**Vehicles & Fleet**
- Total Vehicles
- Breakdown Delays
- On-Time Rate
- Average Load Utilization

**Published Dashboard:**

https://dbc-847c2adb-b1d6.cloud.databricks.com/dashboardsv3/01f1efe46b481c8e831a4530e7d126c4/published?o=7474644672814339

### 10. Workflow Automation

A Databricks Job Workflow named `logistics_analytics_workflow` was created.

- Added the existing ETL Pipeline as a task.
- Configured the pipeline task.
- Executed the workflow.
- Verified successful execution.

### 11. Data Validation

SQL validation queries were executed to check Bronze, Silver, and Gold table records.

All four Gold performance tables were reconciled against the Silver delivery dataset, with total delivery counts of 4,291.

### 12. Conclusion

This project demonstrates an end-to-end Data Engineering workflow using Databricks. It converts raw logistics data into structured and analytics-ready datasets.

The resulting dashboard provides insights into delivery performance, route efficiency, driver productivity, and vehicle utilization.

Project: Fleet & Delivery Performance Analytics
