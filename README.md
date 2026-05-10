# 🛒 Supermarket End-to-End Data Pipeline

A production-grade, automated Data Engineering pipeline designed to process high-velocity retail transactions. This project orchestrates the full data lifecycle—from real-world raw data simulation to cloud-based analytical insights—using a modern distributed architecture.

---

## 🏗️ System Architecture & Workflow

The pipeline follows a decoupled, scalable architecture to ensure data integrity and system reliability. The process starts from a **Kaggle** dataset and moves through a series of transformations before landing in the cloud.

![Project Workflow](/assets/workflow.png)

### 🔄 Data Journey:
1. **Source Layer:** Real-world supermarket sales records sourced from **Kaggle**.
2. **Simulation Layer:** A **Python** engine simulates daily transaction streams and generates batch CSV files.
3. **Storage Layer (Data Lake):** Raw datasets are persisted into **Hadoop HDFS** for distributed, fault-tolerant storage.
4. **Processing Layer (ETL):** **Apache Spark** executes distributed transformation jobs, cleansing the data and modeling it into a Star Schema.
5. **Data Warehouse Layer:** Processed data is loaded into **Snowflake Cloud DWH** for enterprise-level analytics and BI.
6. **Orchestration Layer:** **Apache Airflow** serves as the central control plane, managing task dependencies and real-time monitoring.

---

## 🛠️ Technology Stack

| Layer | Technology | Key Role |
| :--- | :--- | :--- |
| **Data Source** | Kaggle | Source of historical retail transaction data. |
| **Orchestration** | Apache Airflow | Workflow automation, scheduling, and error handling. |
| **Processing** | Apache Spark | Distributed in-memory ETL for high-volume data. |
| **Data Lake** | Hadoop HDFS | Reliable distributed storage for raw landing data. |
| **Cloud Warehouse** | Snowflake | Scalable cloud-native storage for analytical queries. |
| **Containerization** | Docker | Ensuring environment consistency across platforms. |
| **Programming** | Python 3.8+ | Core logic for simulation and data manipulation. |

---

## 📊 Data Modeling (Star Schema)

To optimize query performance for business intelligence, the pipeline transforms flat records into a multi-dimensional **Star Schema**:

* **FACT_SALES:** Central metrics including Quantity, Unit Price, Tax, Total, and Rating.
* **DIM_PRODUCT:** Product categories, product lines, and pricing details.
* **DIM_LOCATION:** Geographic data including Branch and City details.
* **DIM_TIME:** Temporal attributes extracted from timestamps for trend analysis.

---

## 🚀 Deployment & Execution Guide

### 1. Prerequisites
* **Docker** & **Docker Compose** installed.
* **Snowflake** account credentials (configured in the ETL script).

### 2. Launch Infrastructure
Initialize the full stack (Airflow, Spark, Hadoop) by running:
```bash
docker-compose up -d