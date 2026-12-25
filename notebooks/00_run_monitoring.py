# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Run the monitoring cycle
# MAGIC Runs the checks, control tests and findings in order, then adds the results to a history table. Schedule this notebook to make the monitoring continuous.
# MAGIC
# MAGIC * If the data does not agree to source, `02_build_silver` fails and nothing after it runs.
# MAGIC * Each run is compared with the one before, so a rise in exceptions stands out.
# MAGIC * `01_generate_bronze` is not included. It stands in for the ERP extract and only needs to run once.

# COMMAND ----------

for notebook in ["02_build_silver", "03_control_tests", "04_genai_findings"]:
    dbutils.notebook.run(f"./{notebook}", 1800)
    print("Finished", notebook)

# COMMAND ----------

spark.sql("USE CATALOG workspace")
spark.sql("""
CREATE TABLE IF NOT EXISTS audit_gold.monitoring_history
  (run_at TIMESTAMP, control_id STRING, population BIGINT, exceptions BIGINT, exception_value DECIMAL(38,2), rag STRING)""")
spark.sql("""
INSERT INTO audit_gold.monitoring_history
SELECT current_timestamp(), control_id, population, exceptions, CAST(exception_value AS DECIMAL(38,2)), rag FROM audit_gold.control_scorecard""")

# COMMAND ----------

display(spark.sql("""
WITH h AS (SELECT *, LAG(exceptions) OVER (PARTITION BY control_id ORDER BY run_at) AS previous,
                  ROW_NUMBER() OVER (PARTITION BY control_id ORDER BY run_at DESC) AS newest FROM audit_gold.monitoring_history)
SELECT control_id, run_at, previous AS previous_exceptions, exceptions, exceptions - previous AS change, rag
FROM h WHERE newest = 1 ORDER BY control_id"""))
runs = spark.sql("SELECT COUNT(DISTINCT run_at) AS n FROM audit_gold.monitoring_history").first().n
print(f"Monitoring cycle complete. Runs in history: {runs}")
