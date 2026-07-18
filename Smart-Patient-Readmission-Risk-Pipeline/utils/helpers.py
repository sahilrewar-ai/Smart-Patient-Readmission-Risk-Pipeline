"""
=========================================================
Smart Patient Readmission Risk Pipeline

Helper Functions

Purpose:
    Reusable utility functions used across the entire
    data engineering pipeline.

Used By:
    - bronze/generate_data
    - silver/silver_transform
    - gold/gold_aggregations

Contains:
    - Spark Optimization
    - Delta Lake Utilities
    - Data Quality Injection
    - Validation
    - Logging
    - Utility Functions

=========================================================
"""

import os
import sys
import random
from datetime import datetime, timedelta

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)
    
import config as cfg

from pyspark.sql import functions as F



def weighted_choice(options):
    """
    Selects one value from a dictionary based on weights.

    Example:
        {
            "Cardiology": 70,
            "ICU": 20,
            "General Medicine": 10
        }

    Returns:
        "Cardiology" (most likely)
    """

    choices = list(options.keys())
    weights = list(options.values())

    return random.choices(choices, weights=weights, k=1)[0]



def generate_phone():
    """
    Generates a random Indian mobile number.
    """

    first_digit = random.choice(["9", "8", "7", "6"])

    remaining = "".join(random.choices("0123456789", k=9))

    return first_digit + remaining



def inject_nulls(data, col_indices, rate=0.05):
    """
    Randomly injects null values into specified columns.

    Parameters:
        data : list of rows
        col_indices : list of column indexes
        rate : percentage of rows to modify

    Returns:
        Modified data with null values
    """

    total_rows = len(data)
    num_rows = int(total_rows * rate)

    row_indices = random.sample(range(total_rows), num_rows)

    for row_idx in row_indices:
        col_idx = random.choice(col_indices)
        data[row_idx][col_idx] = None

    return data



def inject_inconsistent_categories(
    data,
    col_idx,
    valid_values,
    noise_map,
    rate=0.03
):
    """
    Replaces some category values with inconsistent spellings.
    """

    total_rows = len(data)
    num_rows = int(total_rows * rate)

    row_indices = random.sample(range(total_rows), num_rows)

    for row_idx in row_indices:

        current_value = data[row_idx][col_idx]

        if current_value in noise_map:
            data[row_idx][col_idx] = random.choice(
                noise_map[current_value]
            )

    return data



def inject_date_noise(
    data,
    col_idx,
    max_jitter_days=2,
    rate=0.02
):
    """
    Adds small random date variations.
    """

    total_rows = len(data)
    num_rows = int(total_rows * rate)

    row_indices = random.sample(range(total_rows), num_rows)

    for row_idx in row_indices:

        value = data[row_idx][col_idx]

        if value is None:
            continue

        dt = datetime.strptime(value, "%Y-%m-%d")

        shift = random.randint(
            -max_jitter_days,
            max_jitter_days
        )

        dt = dt + timedelta(days=shift)

        data[row_idx][col_idx] = dt.strftime("%Y-%m-%d")

    return data



def apply_spark_optimizations(spark, optimizations):
    """
    Apply Spark optimizations.
    Skip configs that are not supported in the current Databricks environment.
    """

    print("Applying Spark Optimizations")
    print("=" * 60)

    for key, value in optimizations.items():
        try:
            spark.conf.set(key, value)
            print(f"✓ {key} = {value}")
        except Exception as e:
            print(f"⚠ Skipping {key}")
            print(f"   Reason: {e}")
            

import config as cfg

def write_delta_overwrite(df, table_name):
    """
    Write DataFrame to a Delta table using overwrite mode.
    """

    full_table_name = f"{cfg.CATALOG}.{cfg.SCHEMA}.{table_name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table_name)
    )

    print(f"Table written successfully: {full_table_name}")


import config as cfg

def optimize_table(spark, table_name, zorder_cols=None):
    """
    Optimize a Delta table.
    """

    full_table_name = f"{cfg.CATALOG}.{cfg.SCHEMA}.{table_name}"

    print(f"Optimizing {full_table_name}")

    if zorder_cols:
        spark.sql(
            f"OPTIMIZE {full_table_name} ZORDER BY ({','.join(zorder_cols)})"
        )
    else:
        spark.sql(f"OPTIMIZE {full_table_name}")



import config as cfg

def analyze_table(spark, table_name):
    full_table_name = f"{cfg.CATALOG}.{cfg.SCHEMA}.{table_name}"

    print(f"Analyzing {full_table_name}")

    spark.sql(
        f"ANALYZE TABLE {full_table_name} COMPUTE STATISTICS"
    )


def validate_no_duplicates(df, key_columns, table_name):
    """
    Validate that the specified key columns contain no duplicate records.

    Parameters
    ----------
    df : DataFrame
        Spark DataFrame
    key_columns : list
        List of primary key columns
    table_name : str
        Name of the table being validated
    """

    duplicate_count = (
        df.groupBy(*key_columns)
          .count()
          .filter(F.col("count") > 1)
          .count()
    )

    if duplicate_count == 0:
        print(f"✅ {table_name}: No duplicate records found.")

    else:
        print(f"❌ {table_name}: {duplicate_count} duplicate records found.")


import config as cfg

def log_table_stats(spark, table_name):
    """
    Display basic statistics for a Delta table.

    Parameters
    ----------
    spark : SparkSession
    table_name : str
    """

    full_table_name = f"{cfg.CATALOG}.{cfg.SCHEMA}.{table_name}"

    print("=" * 60)
    print(f"Table Statistics : {full_table_name}")
    print("=" * 60)

    df = spark.table(full_table_name)

    print(f"Rows      : {df.count()}")
    print(f"Columns   : {len(df.columns)}")

    print("\nColumn Names:")

    for column in df.columns:
        print(f"   - {column}")

    print("=" * 60)
















