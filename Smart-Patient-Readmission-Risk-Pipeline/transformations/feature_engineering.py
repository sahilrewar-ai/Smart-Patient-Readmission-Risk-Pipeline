"""
=========================================================
Smart Patient Readmission Risk Pipeline

Feature Engineering Module

Purpose:
    Contains reusable transformation functions used to
    clean, enrich, and engineer features for the
    Silver layer.

Used By:
    silver/silver_transform

Features:
    - Department Standardization
    - Age Group Classification
    - Length of Stay
    - Prior Admission Count
    - Comorbidity Index
    - Admission Month
=========================================================
"""



from pyspark.sql import functions as F
from pyspark.sql.window import Window


def standardize_department(df):
    """
    Standardize department names into consistent values.
    """

    return (
        df.withColumn(
            "department",
            F.when(
                F.lower(F.col("department")).isin(
                    "cardiology",
                    "cardio"
                ),
                "Cardiology"
            )
            .when(
                F.lower(F.col("department")).isin(
                    "general medicine",
                    "medicine",
                    "gen medicine"
                ),
                "General Medicine"
            )
            .when(
                F.lower(F.col("department")).isin(
                    "icu"
                ),
                "ICU"
            )
            .otherwise(F.initcap(F.col("department")))
        )
    )


def calculate_age_group(df):
    """
    Create age_group from age.
    """

    return (
        df.withColumn(
            "age_group",
            F.when(F.col("age") < 18, "Child")
             .when(F.col("age") < 40, "Young Adult")
             .when(F.col("age") < 60, "Adult")
             .otherwise("Senior")
        )
    )




def calculate_length_of_stay(df):
    """
    Calculate patient length of stay in days.
    """

    return (
        df.withColumn(
            "length_of_stay",
            F.greatest(
                F.lit(0),
                F.datediff(
                    F.col("discharge_date"),
                    F.col("admission_date")
                )
            )
        )
    )




def calculate_prior_admission_count(df):
    """
    Calculate the number of prior admissions for each patient.
    """

    window_spec = (
        Window.partitionBy("patient_id")
              .orderBy("admission_date")
    )

    return (
        df.withColumn(
            "prior_admission_count",
            F.row_number().over(window_spec) - 1
        )
    )




def calculate_comorbidity_index(df):
    """
    Calculate a simple comorbidity index based on diagnosis count.
    """

    window_spec = Window.partitionBy("patient_id")

    return (
        df.withColumn(
            "comorbidity_index",
            F.count("diagnosis_id").over(window_spec)
        )
    )






def add_admission_month(df):
    """
    Extract admission month from admission date.
    """

    return (
        df.withColumn(
            "admission_month",
            F.month("admission_date")
        )
    )



