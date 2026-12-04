# SQL Validation & Analytics

## Overview
This folder contains SQL queries used to validate and verify the logistics data across Bronze, Silver, and Gold layers.

## Validation Activities

- Checked record counts in Bronze tables.
- Verified cleaned records in Silver tables.
- Validated Gold performance tables.
- Reconciled delivery counts across Gold datasets.

## SQL File

`data_validation.sql`

## Validation Results

| Layer | Total Delivery Records |
|---|---:|
| Bronze | 4,440 |
| Silver | 4,291 |
| Gold Delivery | 4,291 |

## Outcome

All four Gold performance tables were reconciled against the Silver delivery dataset, with 4,291 total deliveries.
