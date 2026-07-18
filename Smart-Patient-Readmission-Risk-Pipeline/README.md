# Smart Patient Readmission Risk Pipeline

##  Project Overview

The **Smart Patient Readmission Risk Pipeline** is a Data Engineering project built using the **Medallion Architecture (Bronze → Silver → Gold)** in Databricks. The pipeline processes raw hospital patient data, performs data cleaning and feature engineering, and generates business-ready analytical datasets for healthcare insights.

---

##  Objective

The objective of this project is to build an end-to-end data pipeline that:

- Ingests raw patient, diagnosis, and admission data
- Cleans and transforms the data
- Performs feature engineering
- Creates analytical Gold tables
- Generates SQL-based business insights for hospital decision-making

---

##  Architecture

```
Raw Data
    │
    ▼
Bronze Layer
(Raw Delta Tables)
    │
    ▼
Silver Layer
(Cleaned & Enriched Data)
    │
    ▼
Gold Layer
(Business Aggregations)
    │
    ▼
SQL Analytics
(Reports & Insights)
```

---

##  Project Structure

```
Smart-Patient-Readmission-Risk-Pipeline/

├── bronze/
│   └── bronze_ingestion.ipynb
│
├── silver/
│   └── silver_transform.ipynb
│
├── gold/
│   └── gold_aggregations.ipynb
│
├── analytics/
│   └── sql_analytics.ipynb
│
├── transformations/
│   └── feature_engineering.py
│
├── utils/
│   └── helpers.py
│
├── config.py
└── README.md
```

---

##  Technologies Used

- Databricks
- Apache Spark
- PySpark
- Delta Lake
- SQL
- Python

---

##  Medallion Layers

### Bronze Layer

Raw datasets are ingested into Delta tables.

Tables:
- patients_bronze
- diagnoses_bronze
- admissions_bronze

---

### Silver Layer

The Silver layer performs:

- Data Cleaning
- Null Handling
- Duplicate Removal
- Feature Engineering
- Data Enrichment

Output Table:

- silver_admissions_enriched

---

### Gold Layer

Business-ready analytical tables are created.

Tables:

- readmission_by_diagnosis
- department_performance
- age_group_risk
- patient_risk_profile

---

##  SQL Analytics

The SQL Analytics notebook generates insights including:

- Readmission Rate by Diagnosis
- Department Performance
- Age Group Risk Analysis
- Patient Risk Profile
- Healthcare Performance Metrics

---

##  Pipeline Workflow

1. Load raw hospital datasets.
2. Store raw data in Bronze Delta tables.
3. Clean and enrich data in Silver.
4. Generate business aggregations in Gold.
5. Run SQL queries to produce analytical insights.

---

##  Output Tables

| Layer | Table |
|--------|-----------------------------|
| Bronze | patients_bronze |
| Bronze | diagnoses_bronze |
| Bronze | admissions_bronze |
| Silver | silver_admissions_enriched |
| Gold | readmission_by_diagnosis |
| Gold | department_performance |
| Gold | age_group_risk |
| Gold | patient_risk_profile |

---

##  How to Run

1. Open the project in Databricks.
2. Configure the catalog and schema.
3. Run the notebooks in the following order:

- Bronze
- Silver
- Gold
- SQL Analytics

---

##  Key Features

- End-to-End ETL Pipeline
- Medallion Architecture
- Delta Lake Storage
- Data Cleaning & Transformation
- Feature Engineering
- SQL Analytics
- Healthcare Data Insights

---

##  Author

**Sahil REWAR**

Data Engineering Internship Project