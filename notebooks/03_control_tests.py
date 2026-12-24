# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Control tests and scoring
# MAGIC * `audit_gold.risk_control_matrix` - the 15 risks, controls and tests
# MAGIC * `audit_gold.exceptions` - every exception, down to the transaction
# MAGIC * `audit_gold.control_scorecard` - population, exception rate and value per control
# MAGIC * `audit_gold.test_accuracy` - precision and recall against the planted violations
# MAGIC * `audit_gold.false_positive_reduction` - simple rule compared with refined rule
# MAGIC
# MAGIC The tests read `audit_silver` only. `audit_truth` is used at the end, for scoring.

# COMMAND ----------

spark.sql("USE CATALOG workspace")
PERIOD_END = "DATE'2025-12-31'"

# control_id: (process, risk, control, severity, population table, test SQL)
# Every test returns: record_id, owner_id, exception_date, amount, detail
C = {}
C["P2P-01"] = ("Procure-to-Pay", "Vendor is paid twice for one invoice", "Duplicate invoice check on posting", "High", "vendor_invoices", """
  SELECT invoice_id, entered_by, posting_date, amount, CONCAT('Same vendor, reference and amount as ', first_id) FROM (
    SELECT *, FIRST_VALUE(invoice_id) OVER w AS first_id, ROW_NUMBER() OVER w AS rn FROM audit_silver.vendor_invoices WHERE status = 'POSTED'
    WINDOW w AS (PARTITION BY vendor_id, invoice_ref_clean, amount ORDER BY posting_date, invoice_id)) WHERE rn > 1""")
C["P2P-02"] = ("Procure-to-Pay", "Purchase is split to avoid the approval limit", "POs of INR 500,000 or more need senior approval", "High", "purchase_orders", """
  SELECT a.po_id, a.created_by, a.po_date, a.amount, CONCAT(COUNT(*), ' POs to ', a.vendor_id, ' within 2 days, total INR ', SUM(b.amount))
  FROM audit_silver.purchase_orders a JOIN audit_silver.purchase_orders b
    ON a.vendor_id = b.vendor_id AND a.created_by = b.created_by AND ABS(DATEDIFF(a.po_date, b.po_date)) <= 2
  WHERE a.amount < 500000 AND b.amount < 500000
  GROUP BY a.po_id, a.created_by, a.po_date, a.amount, a.vendor_id HAVING SUM(b.amount) >= 500000""")
C["P2P-03"] = ("Procure-to-Pay", "Vendor bills more than was ordered and received", "Three-way match with 5% tolerance", "High", "vendor_invoices", """
  SELECT i.invoice_id, i.entered_by, i.posting_date, CAST(i.amount - g.quantity * p.unit_price AS DECIMAL(18,2)),
         CONCAT('Billed ', i.amount, ' against ', CAST(g.quantity * p.unit_price AS DECIMAL(18,2)), ' received')
  FROM audit_silver.vendor_invoices i JOIN audit_silver.purchase_orders p ON i.po_id = p.po_id
  JOIN (SELECT po_id, SUM(quantity) AS quantity FROM audit_silver.goods_receipts GROUP BY po_id) g ON g.po_id = p.po_id
  WHERE i.status = 'POSTED' AND i.amount > g.quantity * p.unit_price * 1.05""")
C["P2P-04"] = ("Procure-to-Pay", "Spend is committed before approval", "PO must exist before the invoice date", "Medium", "vendor_invoices", """
  SELECT i.invoice_id, p.created_by, i.invoice_date, i.amount, CONCAT('Invoice dated ', DATEDIFF(p.po_date, i.invoice_date), ' days before ', p.po_id)
  FROM audit_silver.vendor_invoices i JOIN audit_silver.purchase_orders p ON i.po_id = p.po_id WHERE i.invoice_date < p.po_date""")
C["P2P-05"] = ("Procure-to-Pay", "One person can commit company spend alone", "PO creator and approver must differ", "High", "purchase_orders", """
  SELECT po_id, created_by, po_date, amount, 'Created and approved by the same user' FROM audit_silver.purchase_orders WHERE created_by = approved_by""")
C["P2P-06"] = ("Procure-to-Pay", "Employee sets up a fictitious vendor", "Vendor and employee bank accounts are compared", "High", "vendors", """
  SELECT v.vendor_id, u.user_id, v.created_date, COALESCE(p.paid, 0), CONCAT('Bank account matches employee ', u.user_id)
  FROM audit_silver.vendors v JOIN audit_silver.users u ON v.bank_account = u.bank_account
  LEFT JOIN (SELECT vendor_id, SUM(amount) AS paid FROM audit_silver.vendor_payments GROUP BY vendor_id) p ON p.vendor_id = v.vendor_id""")
C["P2P-07"] = ("Procure-to-Pay", "Payment is diverted to another bank account", "Pay only to approved vendor accounts", "High", "vendor_payments", """
  SELECT p.payment_id, p.released_by, p.payment_date, p.amount, 'Account is not in the vendor master or the approved change log'
  FROM audit_silver.vendor_payments p JOIN audit_silver.vendors v ON p.vendor_id = v.vendor_id
  LEFT ANTI JOIN audit_silver.vendor_bank_changes c
    ON c.vendor_id = p.vendor_id AND c.old_account = p.bank_account AND p.payment_date < c.change_date
  WHERE p.bank_account <> v.bank_account""")
C["O2C-01"] = ("Order-to-Cash", "Sales are made to customers who may not pay", "Orders above the credit limit need release", "High", "sales_orders", """
  SELECT o.order_id, o.created_by, o.order_date, CAST(o.amount - c.credit_limit AS DECIMAL(18,2)), CONCAT('Order ', o.amount, ' exceeds limit ', c.credit_limit)
  FROM audit_silver.sales_orders o JOIN audit_silver.customers c ON o.customer_id = c.customer_id
  WHERE o.amount > c.credit_limit AND o.credit_released_by IS NULL""")
C["O2C-02"] = ("Order-to-Cash", "Revenue is lost or booked in the wrong period", "Deliveries are invoiced within 15 days", "High", "sales_orders", f"""
  SELECT o.order_id, o.created_by, o.delivery_date, o.amount, CONCAT('Not invoiced ', DATEDIFF({PERIOD_END}, o.delivery_date), ' days after delivery')
  FROM audit_silver.sales_orders o LEFT ANTI JOIN audit_silver.customer_invoices i ON i.order_id = o.order_id
  WHERE o.delivery_date < DATE_SUB({PERIOD_END}, 15)""")
C["O2C-03"] = ("Order-to-Cash", "Unapproved discounts reduce margin", "Discounts above 20% need approval", "Medium", "sales_orders", """
  SELECT order_id, created_by, order_date, CAST(quantity * (list_price - sell_price) AS DECIMAL(18,2)), CONCAT(ROUND(100 * (1 - sell_price / list_price), 1), '% discount without approval')
  FROM audit_silver.sales_orders WHERE sell_price < list_price * 0.8 AND discount_approved_by IS NULL""")
C["TE-01"] = ("Travel & Expense", "Employee is reimbursed twice", "Duplicate claim check", "Medium", "expenses", """
  SELECT expense_id, user_id, expense_date, amount, CONCAT('Same date, merchant and amount as ', first_id) FROM (
    SELECT *, FIRST_VALUE(expense_id) OVER w AS first_id, ROW_NUMBER() OVER w AS rn FROM audit_silver.expenses
    WINDOW w AS (PARTITION BY user_id, expense_date, merchant, amount ORDER BY expense_id)) WHERE rn > 1""")
LIMIT = "CASE category WHEN 'MEALS' THEN 3000 WHEN 'TAXI' THEN 2500 WHEN 'HOTEL' THEN 12000 WHEN 'AIRFARE' THEN 40000 END"
C["TE-02"] = ("Travel & Expense", "Spend exceeds policy", "Claims above the limit need pre-approval", "Low", "expenses", f"""
  SELECT expense_id, user_id, expense_date, CAST(amount - {LIMIT} AS DECIMAL(18,2)), CONCAT(category, ' claim above the policy limit of ', {LIMIT})
  FROM audit_silver.expenses WHERE amount > {LIMIT} AND NOT pre_approved""")
C["TE-03"] = ("Travel & Expense", "Claims are unsupported or false", "Receipt needed above INR 1,000", "Low", "expenses", """
  SELECT expense_id, user_id, expense_date, amount, 'No receipt attached' FROM audit_silver.expenses WHERE amount > 1000 AND NOT has_receipt""")
C["ITGC-01"] = ("IT General Controls", "Leavers can still use company systems", "Access is removed when an employee leaves", "High", "user_access", f"""
  SELECT u.user_id, u.user_id, u.termination_date, CAST(0 AS DECIMAL(18,2)), CONCAT(a.role_code, ' still active ', DATEDIFF({PERIOD_END}, u.termination_date), ' days after leaving')
  FROM audit_silver.user_access a JOIN audit_silver.users u ON a.user_id = u.user_id
  WHERE u.termination_date <= {PERIOD_END} AND a.revoked_date IS NULL""")
C["ITGC-02"] = ("IT General Controls", "One person can create a vendor and pay it", "Conflicting roles are kept apart", "High", "user_access", """
  SELECT v.user_id, v.user_id, GREATEST(v.granted_date, p.granted_date), CAST(0 AS DECIMAL(18,2)), 'Holds VENDOR_MAINTAIN and PAYMENT_RELEASE together'
  FROM audit_silver.user_access v JOIN audit_silver.user_access p ON v.user_id = p.user_id
  WHERE v.role_code = 'VENDOR_MAINTAIN' AND p.role_code = 'PAYMENT_RELEASE' AND v.revoked_date IS NULL AND p.revoked_date IS NULL""")

# COMMAND ----------

rcm = [(k, *v[:4], v[4]) for k, v in C.items()]
spark.createDataFrame(rcm, "control_id string, process string, risk string, control string, severity string, population_table string") \
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("audit_gold.risk_control_matrix")

union = " UNION ALL ".join(
    f"SELECT '{k}' AS control_id, t.* FROM ({v[5]}) AS t(record_id, owner_id, exception_date, amount, detail)" for k, v in C.items())
spark.sql(f"""
CREATE OR REPLACE TABLE audit_gold.exceptions AS
SELECT e.control_id, r.process, r.severity, e.record_id, e.owner_id, u.department AS owner_department, e.exception_date,
       CAST(e.amount AS DECIMAL(18,2)) AS amount, e.detail, current_timestamp() AS tested_at
FROM ({union}) e JOIN audit_gold.risk_control_matrix r ON e.control_id = r.control_id LEFT JOIN audit_silver.users u ON e.owner_id = u.user_id""")

# COMMAND ----------

# Scorecard. RAG thresholds: Red above 0.30% of the population, Amber above 0.15%.
pops = " UNION ALL ".join(f"SELECT '{t}' AS t, COUNT(*) AS n FROM audit_silver.{t}" for t in sorted({v[4] for v in C.values()}))
spark.sql(f"""
CREATE OR REPLACE TABLE audit_gold.control_scorecard AS
SELECT r.control_id, r.process, r.control, r.severity, p.n AS population, COUNT(e.record_id) AS exceptions,
       ROUND(100.0 * COUNT(e.record_id) / p.n, 3) AS exception_rate_pct, COALESCE(SUM(e.amount), 0) AS exception_value,
       CASE WHEN COUNT(e.record_id) / p.n > 0.003 THEN 'Red' WHEN COUNT(e.record_id) / p.n > 0.0015 THEN 'Amber' ELSE 'Green' END AS rag
FROM audit_gold.risk_control_matrix r JOIN ({pops}) p ON p.t = r.population_table LEFT JOIN audit_gold.exceptions e ON e.control_id = r.control_id
GROUP BY r.control_id, r.process, r.control, r.severity, p.n""")
display(spark.table("audit_gold.control_scorecard").orderBy("control_id"))

# COMMAND ----------

# Scoring: were the planted violations found, and was anything flagged wrongly?
spark.sql("""
CREATE OR REPLACE TABLE audit_gold.test_accuracy AS
SELECT control_id, SUM(planted) AS planted, SUM(flagged) AS flagged, SUM(planted * flagged) AS true_positives,
       SUM(flagged * (1 - planted)) AS false_positives, SUM(planted * (1 - flagged)) AS missed,
       ROUND(100.0 * SUM(planted * flagged) / SUM(flagged), 1) AS precision_pct, ROUND(100.0 * SUM(planted * flagged) / SUM(planted), 1) AS recall_pct
FROM (SELECT COALESCE(t.control_id, e.control_id) AS control_id, IF(t.record_id IS NULL, 0, 1) AS planted, IF(e.record_id IS NULL, 0, 1) AS flagged
      FROM audit_truth.planted_violations t FULL OUTER JOIN (SELECT DISTINCT control_id, record_id FROM audit_gold.exceptions) e
        ON t.control_id = e.control_id AND t.record_id = e.record_id) GROUP BY control_id""")
display(spark.table("audit_gold.test_accuracy").orderBy("control_id"))

# COMMAND ----------

# What each simple rule would have flagged before using approvals, reversals and change logs
simple = {
    "P2P-01": "SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER (PARTITION BY vendor_id, invoice_ref_clean, amount ORDER BY posting_date) AS rn FROM audit_silver.vendor_invoices) WHERE rn > 1",
    "P2P-07": "SELECT COUNT(*) FROM audit_silver.vendor_payments p JOIN audit_silver.vendors v ON p.vendor_id = v.vendor_id WHERE p.bank_account <> v.bank_account",
    "O2C-01": "SELECT COUNT(*) FROM audit_silver.sales_orders o JOIN audit_silver.customers c ON o.customer_id = c.customer_id WHERE o.amount > c.credit_limit",
    "O2C-03": "SELECT COUNT(*) FROM audit_silver.sales_orders WHERE sell_price < list_price * 0.8",
    "TE-02": f"SELECT COUNT(*) FROM audit_silver.expenses WHERE amount > {LIMIT}"}
s = " UNION ALL ".join(f"SELECT '{k}' AS control_id, ({q}) AS simple_rule_flags" for k, q in simple.items())
spark.sql(f"""
CREATE OR REPLACE TABLE audit_gold.false_positive_reduction AS
SELECT s.control_id, s.simple_rule_flags, a.flagged AS refined_rule_flags, ROUND(100.0 * (1 - a.flagged / s.simple_rule_flags), 1) AS alerts_reduced_pct
FROM ({s}) s JOIN audit_gold.test_accuracy a ON a.control_id = s.control_id""")
display(spark.table("audit_gold.false_positive_reduction").orderBy("control_id"))

# COMMAND ----------

o = spark.sql("""SELECT SUM(planted) AS p, SUM(flagged) AS f, SUM(true_positives) AS tp FROM audit_gold.test_accuracy""").first()
x = spark.sql("SELECT SUM(simple_rule_flags) AS a, SUM(refined_rule_flags) AS b FROM audit_gold.false_positive_reduction").first()
print(f"{len(C)} controls: {o.f:,} exceptions, recall {o.tp / o.p:.1%}, precision {o.tp / o.f:.1%}")
print(f"Refined rules cut alerts on {len(simple)} controls from {x.a:,} to {x.b:,} ({1 - x.b / x.a:.0%} fewer)")
