# Databricks notebook source
from dotenv import load_dotenv
import os

# COMMAND ----------

load_dotenv()

# COMMAND ----------

VOLUME_PATH = os.getenv('VOLUME_PATH')

# COMMAND ----------

profile_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("mode", "PERMISSIVE")
            .load(os.path.join(VOLUME_PATH, 'scraped_profiles.csv'))
        )

# COMMAND ----------

display(profile_df)

# COMMAND ----------

financials_df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("mode", "PERMISSIVE")
            .load(os.path.join(VOLUME_PATH, 'scraped_financials.csv'))
        )

# COMMAND ----------

display(financials_df)

# COMMAND ----------

TARGET_CATALOG = os.getenv('TARGET_CATALOG')
TARGET_SCHEMA = os.getenv('TARGET_SCHEMA')

# COMMAND ----------

# List all CSV files
files = dbutils.fs.ls(VOLUME_PATH)
# print(files)

# COMMAND ----------

for file in files:
    if file.name.lower().endswith(".csv"):
        # Derive table name from CSV filename
        table_name = file.name.rsplit(".", 1)[0].lower()
        full_table_name = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{table_name}"
        print(f"Processing: {file.name}")
        # Read CSV
        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .option("mode", "PERMISSIVE")
            .load(file.path)
        )

        # Write as Delta table
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(full_table_name)
        )

        print(f"Created table: {full_table_name}")

print("All CSV files processed successfully!")

# COMMAND ----------

