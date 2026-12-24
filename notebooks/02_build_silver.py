# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Build silver
# MAGIC 1. **Completeness:** loaded rows and amounts must agree to the source control totals. The run stops if they do not.
# MAGIC 2. **Cleaning:** money becomes exact decimals, and invoice references are standardised.
# MAGIC 3. **Data quality:** unique keys and valid links between tables.

# COMMAND ----------

spark.sql("USE CATALOG workspace")
TABLES = ["users", "user_access", "vendors", "vendor_bank_changes", "purchase_orders", "goods_receipts", "vendor_invoices",
          "vendor_payments", "customers", "sales_orders", "customer_invoices", "customer_receipts", "expenses"]

# COMMAND ----------

# 1. Completeness and accuracy of the data the tests rely on
parts = []
for t in TABLES:
    amount = "ROUND(SUM(amount), 2)" if "amount" in spark.table(f"audit_bronze.{t}").columns else "CAST(NULL AS DOUBLE)"
    parts.append(f"SELECT '{t}' AS table_name, COUNT(*) AS loaded_row_count, {amount} AS loaded_total_amount FROM audit_bronze.{t}")

spark.sql(f"""
CREATE OR REPLACE TABLE audit_silver.completeness_check AS
SELECT s.table_name, s.source_row_count, l.loaded_row_count, s.source_total_amount, l.loaded_total_amount,
       CASE WHEN s.source_row_count = l.loaded_row_count
             AND ABS(COALESCE(s.source_total_amount, 0) - COALESCE(l.loaded_total_amount, 0)) < 1 THEN 'PASS' ELSE 'FAIL' END AS result,
       current_timestamp() AS checked_at
FROM audit_bronze.control_totals s
LEFT JOIN ({' UNION ALL '.join(parts)}) l ON s.table_name = l.table_name
""")
display(spark.table("audit_silver.completeness_check").orderBy("table_name"))
failed = spark.table("audit_silver.completeness_check").filter("result = 'FAIL'").count()
assert failed == 0, f"{failed} table(s) do not agree to source control totals"

# COMMAND ----------

# 2. Cleaning
MONEY = {"amount", "unit_price", "list_price", "sell_price", "credit_limit"}
for t in TABLES:
    cols = [f"CAST({c} AS DECIMAL(18,2)) AS {c}" if c in MONEY else c for c in spark.table(f"audit_bronze.{t}").columns]
    if t == "vendor_invoices":
        # INV-000123, inv-000123, "INV 000123 " and INV000123 all become INV000123
        cols.append("UPPER(REGEXP_REPLACE(invoice_ref, '[^A-Za-z0-9]', '')) AS invoice_ref_clean")
    spark.sql(f"CREATE OR REPLACE TABLE audit_silver.{t} AS SELECT {', '.join(cols)} FROM audit_bronze.{t}")

# COMMAND ----------

# 3. Data quality: unique keys and valid links
KEYS = {"users": "user_id", "user_access": "access_id", "vendors": "vendor_id", "vendor_bank_changes": "change_id", "purchase_orders": "po_id",
        "goods_receipts": "gr_id", "vendor_invoices": "invoice_id", "vendor_payments": "payment_id", "customers": "customer_id",
        "sales_orders": "order_id", "customer_invoices": "customer_invoice_id", "customer_receipts": "receipt_id", "expenses": "expense_id"}
LINKS = [("user_access", "user_id", "users"), ("purchase_orders", "vendor_id", "vendors"), ("goods_receipts", "po_id", "purchase_orders"),
         ("vendor_invoices", "vendor_id", "vendors"), ("vendor_invoices", "po_id", "purchase_orders"), ("vendor_payments", "invoice_id", "vendor_invoices"),
         ("sales_orders", "customer_id", "customers"), ("customer_invoices", "order_id", "sales_orders"),
         ("customer_receipts", "customer_invoice_id", "customer_invoices"), ("expenses", "user_id", "users")]
checks = [f"SELECT 'unique_key' AS check_type, '{t}.{k}' AS check_name, COUNT(*) - COUNT(DISTINCT {k}) AS failures FROM audit_silver.{t}" for t, k in KEYS.items()]
checks += [f"SELECT 'valid_link', '{c}.{k} -> {p}', COUNT(*) FROM audit_silver.{c} c LEFT ANTI JOIN audit_silver.{p} p ON c.{k} = p.{k} WHERE c.{k} IS NOT NULL"
           for c, k, p in LINKS]
spark.sql("CREATE OR REPLACE TABLE audit_silver.data_quality_results AS "
          "SELECT *, CASE WHEN failures = 0 THEN 'PASS' ELSE 'FAIL' END AS result FROM (" + " UNION ALL ".join(checks) + ")")
display(spark.table("audit_silver.data_quality_results"))
failed = spark.table("audit_silver.data_quality_results").filter("result = 'FAIL'").count()
assert failed == 0, f"{failed} data quality check(s) failed"
print(f"PASS: {len(TABLES)} tables agree to source, {len(checks)} data quality checks passed")
