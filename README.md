# Fleet & Delivery Performance Analytics

## Project Overview
An end-to-end Data Engineering project built using Databricks to analyze logistics, fleet operations, delivery performance, routes, and driver efficiency.

The project implements a Medallion Architecture (Bronze, Silver, and Gold) using Lakeflow Spark Declarative Pipelines and provides business insights through a Databricks AI/BI Dashboard.

## Tools & Technologies
- Databricks
- Python
- SQL
- Lakeflow Spark Declarative Pipelines
- AI/BI Dashboards
- GitHub

## Project Architecture

![Fleet & Delivery Architecture](documentation/Fleet%20%26%20Delivery%20Analytics%20Architecture.png)

**Bronze Layer:** Ingested raw logistics data.

**Silver Layer:** Cleaned, validated, and transformed the data.

**Gold Layer:** Created analytics-ready performance tables.

## Datasets
- Drivers
- Vehicles
- Routes
- Deliveries

The project uses synthetic logistics data covering January–June 2026.

## Key Results

| Metric | Result |
|---|---:|
| Total Deliveries | 4,291 |
| On-Time Delivery Rate | 74.8% |
| Late Deliveries | 1,045 |
| Total Routes | 24 |
| Total Drivers | 40 |
| Total Vehicles | 32 |

## Dashboard
The Databricks AI/BI Dashboard includes:
- Delivery Overview
- Routes & Drivers Performance
- Vehicles & Fleet Performance

[View Published Dashboard](https://dbc-847c2adb-b1d6.cloud.databricks.com/dashboardsv3/01f1efe46b481c8e831a4530e7d126c4/published?o=7474644672814339)

## Workflow
Created and successfully executed a Databricks Job Workflow to run the Fleet & Delivery Performance Analytics pipeline.

## Repository Structure
- `notebooks/` – Notebook information
- `pipeline/` – Pipeline documentation
- `sql/` – SQL validation queries
- `dashboard/` – Dashboard details
- `documentation/` – Project documentation
- `screenshots/` – Project screenshots
- `data/` – Dataset information

## Learning Outcomes
- Implemented Bronze, Silver, and Gold architecture.
- Performed data cleaning and quality validation.
- Built analytics-ready Gold tables.
- Developed an interactive AI/BI Dashboard.
- Created and executed a Databricks Workflow.
