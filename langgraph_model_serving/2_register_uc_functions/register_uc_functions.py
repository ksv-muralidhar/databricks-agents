# Databricks notebook source
# %pip install -r ../requirements.txt

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

from dotenv import load_dotenv
import os
load_dotenv()

# COMMAND ----------

CATALOG_NAME = os.getenv("TARGET_CATALOG")
SCHEMA_NAME = os.getenv("TARGET_SCHEMA")

# COMMAND ----------

dbutils.widgets.text('CATALOG_NAME', CATALOG_NAME)
dbutils.widgets.text('SCHEMA_NAME', SCHEMA_NAME)

# COMMAND ----------

len("investing_com_catalog__investing_com_schema__unq_vals_proftbl")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION investing_com_catalog.investing_com_schema.unq_vals_fintbl(
# MAGIC   column_name STRING COMMENT 'Name of the column whose unique values to lookup.'
# MAGIC )
# MAGIC RETURNS TABLE
# MAGIC COMMENT 'Returns the top 1000 sorted unique values in the specified column of investing_com_catalog.investing_com_schema.scraped_financials table. This function/tool must not be used for columns like Value, id, etc that mostly have all unique values.'
# MAGIC RETURN 
# MAGIC SELECT DISTINCT
# MAGIC CASE
# MAGIC   WHEN column_name = 'FY' THEN FY
# MAGIC   WHEN column_name = 'Currency' THEN Currency
# MAGIC   WHEN column_name = 'Particulars' THEN Particulars
# MAGIC   WHEN column_name = 'Year' THEN Year
# MAGIC   WHEN column_name = 'Day' THEN Day
# MAGIC   WHEN column_name = 'Month' THEN Month
# MAGIC END AS unique_values
# MAGIC FROM investing_com_catalog.investing_com_schema.scraped_financials
# MAGIC ORDER BY unique_values LIMIT 1000;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION investing_com_catalog.investing_com_schema.unq_vals_proftbl(
# MAGIC   column_name STRING COMMENT 'Name of the column whose unique values to lookup.'
# MAGIC )
# MAGIC RETURNS TABLE
# MAGIC COMMENT 'Returns the top 1000 sorted unique values in the specified column of investing_com_catalog.investing_com_schema.scraped_profiles table. This function/tool must not be used for columns like id, company_name, etc that mostly have all unique values.'
# MAGIC RETURN 
# MAGIC SELECT DISTINCT
# MAGIC CASE
# MAGIC   WHEN column_name = 'secondary_industry' THEN secondary_industry
# MAGIC   WHEN column_name = 'primary_industry' THEN primary_industry
# MAGIC   WHEN column_name = 'Country' THEN Country
# MAGIC END AS unique_values
# MAGIC FROM investing_com_catalog.investing_com_schema.scraped_profiles
# MAGIC ORDER BY unique_values LIMIT 1000;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION investing_com_catalog.investing_com_schema.sim_vals_fintbl(
# MAGIC   column_name STRING COMMENT 'Name of the column to search for.',
# MAGIC   search_string STRING COMMENT 'String to search for.'
# MAGIC )
# MAGIC RETURNS TABLE
# MAGIC COMMENT 'Returns the top 100 values in the specified column of investing_com_catalog.investing_com_schema.scraped_financials table containing the search string.'
# MAGIC RETURN 
# MAGIC WITH source_data AS (
# MAGIC     SELECT
# MAGIC         CASE
# MAGIC             WHEN column_name = 'FY' THEN CAST(FY AS string)
# MAGIC             WHEN column_name = 'Currency' THEN CAST(Currency AS string)
# MAGIC             WHEN column_name = 'Particulars' THEN CAST(Particulars AS string)
# MAGIC             -- WHEN column_name = 'Year' THEN `Year`
# MAGIC             -- WHEN column_name = 'Day' THEN `Day`
# MAGIC             -- WHEN column_name = 'Month' THEN `Month`
# MAGIC         END AS col_value
# MAGIC     FROM investing_com_catalog.investing_com_schema.scraped_financials
# MAGIC )
# MAGIC SELECT DISTINCT col_value AS result
# MAGIC FROM source_data
# MAGIC WHERE col_value IS NOT NULL
# MAGIC   AND LOWER(col_value) RLIKE CONCAT(
# MAGIC       '(^|[^a-z0-9_])',
# MAGIC       LOWER(search_string),
# MAGIC       '([^a-z0-9_]|$)'
# MAGIC   )
# MAGIC ORDER BY result LIMIT 100;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION investing_com_catalog.investing_com_schema.sim_vals_proftbl(
# MAGIC   column_name STRING COMMENT 'Name of the column to search for.',
# MAGIC   search_string STRING COMMENT 'String to search for.'
# MAGIC )
# MAGIC RETURNS TABLE
# MAGIC COMMENT 'Returns the top 100 values in the specified column of investing_com_catalog.investing_com_schema.scraped_profiles table containing the search string.'
# MAGIC RETURN 
# MAGIC WITH source_data AS (
# MAGIC     SELECT
# MAGIC         CASE
# MAGIC   WHEN column_name = 'secondary_industry' THEN secondary_industry
# MAGIC   WHEN column_name = 'primary_industry' THEN primary_industry
# MAGIC   WHEN column_name = 'Country' THEN Country
# MAGIC   WHEN column_name = 'company_name' THEN company_name
# MAGIC         END AS col_value
# MAGIC     FROM investing_com_catalog.investing_com_schema.scraped_profiles
# MAGIC )
# MAGIC SELECT DISTINCT col_value AS result
# MAGIC FROM source_data
# MAGIC WHERE col_value IS NOT NULL
# MAGIC   AND LOWER(col_value) RLIKE CONCAT(
# MAGIC       '(^|[^a-z0-9_])',
# MAGIC       LOWER(search_string),
# MAGIC       '([^a-z0-9_]|$)'
# MAGIC   )
# MAGIC ORDER BY result LIMIT 100;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM investing_com_catalog.investing_com_schema.fetch_unique_values_in_scraped_financials_table_column('Year');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM investing_com_catalog.investing_com_schema.fetch_unique_values_in_scraped_profiles_table_column('primary_industry');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM investing_com_catalog.investing_com_schema.fetch_values_in_scraped_profiles_table_column_having_search_string('company_name', 'hcl')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM investing_com_catalog.investing_com_schema.fetch_values_in_scraped_profiles_table_column_having_search_string('secondary_industry', 'it')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM investing_com_catalog.investing_com_schema.fetch_values_in_scraped_financials_table_column_having_search_string('Particulars', 'revenue')

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
functions = w.functions.list(catalog_name=CATALOG_NAME, schema_name=SCHEMA_NAME)

function_names = []
for fn in functions:
    function_names.append(fn.full_name)

function_names

# COMMAND ----------

from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from databricks_langchain import UCFunctionToolkit

toolkit = UCFunctionToolkit(function_names=function_names)

# COMMAND ----------

toolkit.tools[0]

# COMMAND ----------

toolkit.tools[0].invoke(input={'column_name': 'FY'})

# COMMAND ----------

toolkit.tools[1].invoke(input={'column_name': 'Country'})

# COMMAND ----------

toolkit.tools[1].invoke(input={'column_name': 'primary_industry'})

# COMMAND ----------

toolkit.tools[1].invoke(input={'column_name': 'secondary_industry'})

# COMMAND ----------

