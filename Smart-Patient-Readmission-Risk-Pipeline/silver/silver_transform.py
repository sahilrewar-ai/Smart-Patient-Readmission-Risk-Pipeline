# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Data Cleaning & Feature Engineering
# MAGIC
# MAGIC This notebook reads Bronze Delta tables, cleans the raw data,
# MAGIC performs feature engineering, and writes the Silver Delta table.
# MAGIC
# MAGIC Pipeline:
# MAGIC
# MAGIC Bronze
# MAGIC ↓
# MAGIC
# MAGIC Cleaning
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC Feature Engineering
# MAGIC
# MAGIC ↓
# MAGIC
# MAGIC Silver Delta Table

# COMMAND ----------

import sys, os, importlib

PROJECT_ROOT = "/Workspace/Users/rewarsahil2005@gmail.com/Smart-Patient-Readmission-Risk-Pipeline"

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

for mod_name in list(sys.modules.keys()):
    if mod_name in (
        "config",
        "utils",
        "utils.helpers",
        "transformations",
        "transformations.feature_engineering",
    ):
        del sys.modules[mod_name]

importlib.invalidate_caches()


from pyspark.sql import functions as F

import config as cfg

from utils.helpers import (
    optimize_table,
    analyze_table,
    write_delta_overwrite,
    validate_no_duplicates,
    log_table_stats
)

from transformations.feature_engineering import (
    standardize_department,
    calculate_age_group,
    calculate_length_of_stay,
    calculate_prior_admission_count,
    calculate_comorbidity_index,
    add_admission_month
)

# COMMAND ----------

patients_df = spark.table(
    f"{cfg.CATALOG}.{cfg.SCHEMA}.{cfg.BRONZE_PATIENTS}"
)

diagnoses_df = spark.table(
    f"{cfg.CATALOG}.{cfg.SCHEMA}.{cfg.BRONZE_DIAGNOSES}"
)

admissions_df = spark.table(
    f"{cfg.CATALOG}.{cfg.SCHEMA}.{cfg.BRONZE_ADMISSIONS}"
)

# COMMAND ----------

silver_df = (
    admissions_df
    .join(patients_df, on="patient_id", how="left")
    .join(diagnoses_df, on="diagnosis_id", how="left")
)

# COMMAND ----------

print(silver_df.columns)

# COMMAND ----------

silver_df = silver_df.fillna({

    "name": "Unknown",

    "contact": "Unavailable",

    "physician": "Unknown Doctor"

})


silver_df = silver_df.dropDuplicates(
    ["admission_id"]
)

# COMMAND ----------

silver_df = standardize_department(silver_df)

silver_df = calculate_age_group(silver_df)

silver_df = calculate_prior_admission_count(silver_df)

silver_df = calculate_comorbidity_index(silver_df)

silver_df = add_admission_month(silver_df)

# COMMAND ----------

spark.table("workspace.smart_patient_pipeline.admissions_bronze").printSchema()

# COMMAND ----------

write_delta_overwrite(
    silver_df,
    cfg.SILVER_ADMISSIONS
)

# COMMAND ----------

optimize_table(

    spark,

    cfg.SILVER_ADMISSIONS,

    cfg.ZORDER_COLUMNS.get(cfg.SILVER_ADMISSIONS)

)

# COMMAND ----------

analyze_table(
    spark,
    cfg.SILVER_ADMISSIONS
)

# COMMAND ----------

validate_no_duplicates(

    silver_df,

    ["admission_id"],

    cfg.SILVER_ADMISSIONS

)

# COMMAND ----------

log_table_stats(

    spark,

    cfg.SILVER_ADMISSIONS

)