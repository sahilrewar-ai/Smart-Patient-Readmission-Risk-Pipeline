# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Business Aggregations
# MAGIC
# MAGIC This notebook creates business-ready analytical tables
# MAGIC from the Silver layer.
# MAGIC
# MAGIC Outputs:
# MAGIC
# MAGIC • Readmission by Diagnosis
# MAGIC • Department Performance
# MAGIC • Age Group Risk
# MAGIC • Patient Risk Profile

# COMMAND ----------

import sys
import importlib

PROJECT_ROOT = "/Workspace/Users/rewarsahil2005@gmail.com/Smart-Patient-Readmission-Risk-Pipeline"

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

importlib.invalidate_caches()

from pyspark.sql import functions as F

import config as cfg

from utils.helpers import (
    write_delta_overwrite,
    optimize_table,
    analyze_table,
    log_table_stats
)

# COMMAND ----------

silver_df = spark.table(
    f"{cfg.CATALOG}.{cfg.SCHEMA}.{cfg.SILVER_ADMISSIONS}"
)

# COMMAND ----------

readmission_by_diagnosis = (

    silver_df

    .groupBy("category")

    .agg(

        F.count("*").alias("total_admissions"),

        F.sum("readmitted_within_30_days")
            .alias("readmissions"),

        F.round(

            F.avg("readmitted_within_30_days") * 100,

            2

        ).alias("readmission_rate")

    )

)

# COMMAND ----------

# Readmission by Diagnosis

readmission_by_diagnosis = (

    silver_df

    .groupBy("category")

    .agg(

        F.count("*").alias("total_admissions"),

        F.sum("readmitted_within_30_days").alias("readmissions"),

        F.round(

            F.avg("readmitted_within_30_days") * 100,

            2

        ).alias("readmission_rate")

    )

)

display(readmission_by_diagnosis)

# COMMAND ----------

write_delta_overwrite(

    readmission_by_diagnosis,

    cfg.READMISSION_BY_DIAGNOSIS

)

# COMMAND ----------

department_performance = (

    silver_df

    .groupBy("department")

    .agg(

        F.count("*").alias("total_cases"),

        F.round(

            F.avg("length_of_stay"),

            2

        ).alias("avg_los"),

        F.round(

            F.avg("readmitted_within_30_days") * 100,

            2

        ).alias("readmission_rate")

    )

)

display(department_performance)

# COMMAND ----------

age_group_risk = (
    silver_df
    .groupBy("age_group")
    .agg(
        F.count("*").alias("total_admissions"),
        F.sum("readmitted_within_30_days").alias("readmissions"),
        F.round(
            F.avg("readmitted_within_30_days") * 100,
            2
        ).alias("readmission_rate")
    )
)

display(age_group_risk)

write_delta_overwrite(
    age_group_risk,
    cfg.AGE_GROUP_RISK
)

# COMMAND ----------

patient_risk_profile = (
    silver_df
    .select(
        "patient_id",
        "name",
        "age",
        "age_group",
        "department",
        "prior_admission_count",
        "comorbidity_index",
        "length_of_stay",
        "readmitted_within_30_days"
    )
)

display(patient_risk_profile)

write_delta_overwrite(
    patient_risk_profile,
    cfg.PATIENT_RISK_PROFILE
)

# COMMAND ----------

write_delta_overwrite(

    department_performance,

    cfg.DEPARTMENT_PERFORMANCE

)

# COMMAND ----------

spark.sql(f"SHOW TABLES IN {cfg.CATALOG}.{cfg.SCHEMA}").show(truncate=False)

# COMMAND ----------

print(cfg.ZORDER_COLUMNS[cfg.PATIENT_RISK_PROFILE])

# COMMAND ----------

gold_tables = [
    cfg.READMISSION_BY_DIAGNOSIS,
    cfg.DEPARTMENT_PERFORMANCE,
    cfg.AGE_GROUP_RISK,
    cfg.PATIENT_RISK_PROFILE
]

for table in gold_tables:

    optimize_table(
        spark,
        table,
        cfg.ZORDER_COLUMNS.get(table)
    )

    analyze_table(
        spark,
        table
    )

    log_table_stats(
        spark,
        table
    )

# COMMAND ----------

print("=" * 60)
print("GOLD LAYER COMPLETED SUCCESSFULLY")
print("=" * 60)

print("Generated Tables:")

print(f"1. {cfg.READMISSION_BY_DIAGNOSIS}")
print(f"2. {cfg.DEPARTMENT_PERFORMANCE}")
print(f"3. {cfg.AGE_GROUP_RISK}")
print(f"4. {cfg.PATIENT_RISK_PROFILE}")