# Project Legacy-to-Modern: Data Migration & Orchestration

## Overview

This repository contains a robust ETL (Extract, Transform, Load) pipeline orchestrator designed to modernize legacy system infrastructure. The project focuses on migrating complex sales and operational data from a **legacy Visual FoxPro 9.0 system (MyBiz 2023)** into a modern, scalable **Data Warehouse environment**.

By utilizing **Apache Airflow**, this project replaces manual, fragmented FoxPro procedures with automated, reliable, and version-controlled data pipelines. It transforms raw transactional data from the MyBiz system into structured analytical datasets, ensuring data integrity and consistency across multiple sales branches.

## Project Highlights

- **Legacy Migration:** Refactored complex business logic and procedural scripts from Visual FoxPro into modular Python-based data workflows.
- **Data Cleansing:** Implemented robust sanitization protocols for customer data, phone numbers, and location-based city categorization.
- **Automated Orchestration:** Utilized Apache Airflow DAGs to handle complex dependency management, task retries, and bulk data insertions.
- **Business Logic Replication:** Replicated intricate legacy `DO CASE` structures into Python functions to ensure data categorization consistency.
- **Data Security:** Implemented industry best practices for credential management using Airflow `BaseHook` and secure `Connections` to prevent hardcoded secrets.

## DAGs Documentation

Our data orchestration logic is divided into the following specialized pipelines:

| Filename                  | Description                                                                                                                                                                                          |
| :------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `etl_foxpro_legacy.py`    | **Legacy Core Migrator:** Handles historical migration from FoxPro (MyBiz 2023). Manages fact extraction for departments/customers, data cleansing, and dimension synchronization with legacy logic. |
| `etl_item_sales_daily.py` | **Daily Sales Pipeline:** Processes daily item-level sales per partner. Standardizes cashier/retail data and performs bulk upserts into the warehouse.                                               |
| `etl_sales_els.py`        | **Monthly Sales Aggregator:** Aggregates monthly sales metrics with branch-based city mapping and automated resolution of text inconsistencies.                                                      |
| `exampledag.py`           | **Boilerplate/Template:** Standard Astronomer example for TaskFlow API reference.                                                                                                                    |

## Project Contents

- `dags/`: Contains the primary orchestration workflows.
- `Dockerfile`: Custom environment configuration for the Astronomer Runtime.
- `requirements.txt`: Project dependencies, including `pymysql`.
- `airflow_settings.yaml`: Local development configurations for Airflow Connections (Source & Target DBs).

## Pipeline Logic

The migration pipeline executes in the following sequence to ensure data consistency:

1.  **Fact Extraction (Departments):** Extracts transactional summaries and loads them into staging tables.
2.  **Fact Extraction (Customers):** Aggregates customer-level sales data with cleansing protocols.
3.  **Dimension Synchronization:** Dynamically synchronizes master data by translating legacy logic into current dimensions.
4.  **Transaction Log:** Archives customer-specific transaction details for historical auditing.

## Deployment & Development

This project is built to run on the Astronomer CLI.

1.  **Initialize the Environment:**
    ```bash
    astro dev start
    ```
2.  **Configure Connections:** Ensure `mysql_source` and `mysql_target` are configured in your Airflow UI or `airflow_settings.yaml` to point to your MyBiz database instances.

## Contact

Developed as part of an end-to-end data engineering initiative by **Thomas Andrianto**. For inquiries regarding system architecture or migration methodologies, feel free to reach out.
