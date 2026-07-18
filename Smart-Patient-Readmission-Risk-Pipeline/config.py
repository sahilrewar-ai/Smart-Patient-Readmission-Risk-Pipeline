"""
=========================================================
Smart Patient Readmission Risk Pipeline
Configuration File

Purpose:
    Central configuration for the entire pipeline.

Used By:
    - bronze/generate_data
    - silver/silver_transform
    - gold/gold_aggregations
    - analytics/sql_analytics
    - utils/helpers.py

Author:
    SAHIL REWAR
=========================================================
"""

# =========================================================
# Unity Catalog Configuration
# =========================================================

CATALOG = "workspace"
SCHEMA = "smart_patient_pipeline"

# =========================================================
# Random Seed
# =========================================================

RANDOM_SEED = 42

# =========================================================
# Dataset Size
# =========================================================

NUM_PATIENTS = (200, 250)

NUM_ADMISSIONS = (500, 700)

DATA_WINDOW_DAYS = 365


# =========================================================
# Diagnosis Master Data
# =========================================================

DIAGNOSIS_CATALOG = [

    ("D001", "I21", "Cardiovascular"),
    ("D002", "I50", "Cardiovascular"),

    ("D003", "J18", "Respiratory"),
    ("D004", "J44", "Respiratory"),

    ("D005", "C34", "Oncology"),
    ("D006", "C50", "Oncology"),

    ("D007", "E11", "Endocrine"),
    ("D008", "N18", "Renal"),

    ("D009", "K35", "Gastrointestinal"),
    ("D010", "M16", "Orthopedic"),

    ("D011", "G40", "Neurology"),
    ("D012", "A41", "Infectious")

]

# =========================================================
# Diagnosis Distribution
# =========================================================

DIAGNOSIS_WEIGHTS = [

    12, 10,   # Cardiovascular

    10, 8,    # Respiratory

    8, 6,     # Oncology

    9,        # Endocrine

    7,        # Renal

    8,        # Gastrointestinal

    9,        # Orthopedic

    6,        # Neurology

    7         # Infectious

]


# =========================================================
# Hospital Departments
# =========================================================

DEPARTMENTS = [

    "Cardiology",

    "General Medicine",

    "Orthopedics",

    "Neurology",

    "Oncology",

    "Pulmonology",

    "ICU"

]


# =========================================================
# Diagnosis Category -> Department Mapping
# =========================================================

CATEGORY_DEPARTMENT_MAP = {

    "Cardiovascular": {
        "Cardiology": 72,
        "ICU": 20,
        "General Medicine": 8
    },

    "Respiratory": {
        "Pulmonology": 70,
        "ICU": 20,
        "General Medicine": 10
    },

    "Oncology": {
        "Oncology": 80,
        "General Medicine": 20
    },

    "Endocrine": {
        "General Medicine": 80,
        "ICU": 20
    },

    "Renal": {
        "General Medicine": 80,
        "ICU": 20
    },

    "Gastrointestinal": {
        "General Medicine": 90,
        "ICU": 10
    },

    "Orthopedic": {
        "Orthopedics": 90,
        "ICU": 10
    },

    "Neurology": {
        "Neurology": 80,
        "ICU": 20
    },

    "Infectious": {
        "General Medicine": 70,
        "ICU": 30
    }

}


# =========================================================
# Department-wise Physicians
# =========================================================

PHYSICIANS = {

    "Cardiology": [
        "Dr. Raj Sharma",
        "Dr. Amit Verma",
        "Dr. Neha Kapoor"
    ],

    "General Medicine": [
        "Dr. Priya Singh",
        "Dr. Vivek Gupta",
        "Dr. Karan Mehta"
    ],

    "Orthopedics": [
        "Dr. Rahul Jain",
        "Dr. Arjun Patel"
    ],

    "Neurology": [
        "Dr. Sneha Rao",
        "Dr. Aditya Nair"
    ],

    "Oncology": [
        "Dr. Ritu Malhotra",
        "Dr. Sandeep Kulkarni"
    ],

    "Pulmonology": [
        "Dr. Mohit Bansal",
        "Dr. Swati Joshi"
    ],

    "ICU": [
        "Dr. Anil Deshmukh",
        "Dr. Pooja Iyer"
    ]

}



# =========================================================
# Base Length of Stay (Department-wise)
# =========================================================

BASE_LOS_RANGES = {

    "Cardiology": (3, 8),

    "General Medicine": (2, 6),

    "Orthopedics": (4, 9),

    "Neurology": (3, 7),

    "Oncology": (5, 10),

    "Pulmonology": (3, 7),

    "ICU": (6, 12)

}



# =========================================================
# Data Quality Simulation
# =========================================================

NULL_INJECTION_RATE = 0.05

INCONSISTENT_CATEGORY_RATE = 0.03

DATE_NOISE_DAYS = 2



# =========================================================
# Bronze Tables
# =========================================================

BRONZE_PATIENTS = "patients_bronze"

BRONZE_DIAGNOSES = "diagnoses_bronze"

BRONZE_ADMISSIONS = "admissions_bronze"


# =========================================================
# Silver Tables
# =========================================================

SILVER_ADMISSIONS = "silver_admissions_enriched"


# =========================================================
# Gold Tables
# =========================================================

READMISSION_BY_DIAGNOSIS = "readmission_by_diagnosis"

DEPARTMENT_PERFORMANCE = "department_performance"

AGE_GROUP_RISK = "age_group_risk"

PATIENT_RISK_PROFILE = "patient_risk_profile"




# =========================================================
# Spark Optimizations
# =========================================================

SPARK_OPTIMIZATIONS = {

    "spark.sql.adaptive.enabled": "true",

    "spark.sql.adaptive.coalescePartitions.enabled": "true",

    "spark.sql.adaptive.skewJoin.enabled": "true",

    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",

    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",

    "spark.sql.autoBroadcastJoinThreshold": "10485760",

    "spark.sql.shuffle.partitions": "200",

    "spark.databricks.delta.optimizeWrite.enabled": "true",

    "spark.databricks.delta.autoCompact.enabled": "true"

}




# =========================================================
# Delta ZORDER Configuration
# =========================================================

ZORDER_COLUMNS = {

    BRONZE_ADMISSIONS: [
        "patient_id",
        "admission_date"
    ],

    SILVER_ADMISSIONS: [
        "patient_id",
        "admission_date",
        "department"
    ],

    READMISSION_BY_DIAGNOSIS: [
        "category"
    ],

    DEPARTMENT_PERFORMANCE: [
        "department"
    ],

    AGE_GROUP_RISK: [
        "age_group"
    ],

    PATIENT_RISK_PROFILE: [
        "patient_id"
    ]

}