# Databricks notebook source
# MAGIC %md
# MAGIC # SQL Analytics
# MAGIC
# MAGIC This notebook contains business analytics queries on the Gold Layer.
# MAGIC
# MAGIC Business Questions:
# MAGIC
# MAGIC 1. Which diagnosis categories have the highest readmission rate?
# MAGIC
# MAGIC 2. Which departments perform best?
# MAGIC
# MAGIC 3. Which age group has highest risk?
# MAGIC
# MAGIC 4. Which patients have highest risk profile?

# COMMAND ----------

# Set Catalog and Schema

CATALOG = "workspace"
SCHEMA = "smart_patient_pipeline"

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

print(f"Using Catalog: {CATALOG}")
print(f"Using Schema : {SCHEMA}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM readmission_by_diagnosis
# MAGIC ORDER BY readmission_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM department_performance
# MAGIC ORDER BY readmission_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM age_group_risk
# MAGIC ORDER BY readmission_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM patient_risk_profile
# MAGIC ORDER BY
# MAGIC comorbidity_index DESC,
# MAGIC prior_admission_count DESC,
# MAGIC length_of_stay DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     department,
# MAGIC     total_cases,
# MAGIC     avg_los,
# MAGIC     readmission_rate
# MAGIC FROM department_performance
# MAGIC ORDER BY total_cases DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     age_group,
# MAGIC     readmission_rate
# MAGIC FROM age_group_risk
# MAGIC ORDER BY readmission_rate DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     category,
# MAGIC     readmission_rate
# MAGIC FROM readmission_by_diagnosis
# MAGIC ORDER BY readmission_rate DESC;

# COMMAND ----------

print("=" * 60)
print("SQL ANALYTICS COMPLETED")
print("=" * 60)