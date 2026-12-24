# Test workpapers

One entry per control: what was tested, how, what was found, and what the test cannot see.

* **Period:** 1 January to 31 December 2025
* **Data:** synthetic, INR. The full population was tested, with no sampling.
* **Completeness:** row counts and amounts for all 13 tables agreed to source control totals before testing (`02_build_silver`).
* **Results:** from the Databricks run on 24 December 2026.

## P2P-01: Duplicate invoice check on posting

**Risk:** Vendor is paid twice for one invoice  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT invoice_id, entered_by, posting_date, amount, CONCAT('Same vendor, reference and amount as ', first_id) FROM (
  SELECT *, FIRST_VALUE(invoice_id) OVER w AS first_id, ROW_NUMBER() OVER w AS rn FROM audit_silver.vendor_invoices WHERE status = 'POSTED'
  WINDOW w AS (PARTITION BY vendor_id, invoice_ref_clean, amount ORDER BY posting_date, invoice_id)) WHERE rn > 1
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 57,175 rows in `vendor_invoices` | 150 | 0.262% | 17,892,852.41 | 0 |

Value is the total of the duplicate invoices.

**Limitation:** Misses duplicates where the amount was also changed. A reference typed with a wrong digit is not matched.

## P2P-02: POs of INR 500,000 or more need senior approval

**Risk:** Purchase is split to avoid the approval limit  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT a.po_id, a.created_by, a.po_date, a.amount, CONCAT(COUNT(*), ' POs to ', a.vendor_id, ' within 2 days, total INR ', SUM(b.amount))
FROM audit_silver.purchase_orders a JOIN audit_silver.purchase_orders b
  ON a.vendor_id = b.vendor_id AND a.created_by = b.created_by AND ABS(DATEDIFF(a.po_date, b.po_date)) <= 2
WHERE a.amount < 500000 AND b.amount < 500000
GROUP BY a.po_id, a.created_by, a.po_date, a.amount, a.vendor_id HAVING SUM(b.amount) >= 500000
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 60,000 rows in `purchase_orders` | 219 | 0.365% | 83,277,298.04 | 8 |

Value is the total of the POs in each split group.

**Limitation:** Two ordinary POs placed close together can look like splitting. All 8 false positives here were four such pairs, so each group needs review.

## P2P-03: Three-way match with 5% tolerance

**Risk:** Vendor bills more than was ordered and received  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT i.invoice_id, i.entered_by, i.posting_date, CAST(i.amount - g.quantity * p.unit_price AS DECIMAL(18,2)),
       CONCAT('Billed ', i.amount, ' against ', CAST(g.quantity * p.unit_price AS DECIMAL(18,2)), ' received')
FROM audit_silver.vendor_invoices i JOIN audit_silver.purchase_orders p ON i.po_id = p.po_id
JOIN (SELECT po_id, SUM(quantity) AS quantity FROM audit_silver.goods_receipts GROUP BY po_id) g ON g.po_id = p.po_id
WHERE i.status = 'POSTED' AND i.amount > g.quantity * p.unit_price * 1.05
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 57,175 rows in `vendor_invoices` | 200 | 0.350% | 4,529,221.12 | 0 |

Value is the amount billed above goods received.

**Limitation:** The 5% tolerance hides small, repeated overbilling.

## P2P-04: PO must exist before the invoice date

**Risk:** Spend is committed before approval  
**Process:** Procure-to-Pay  
**Severity:** Medium

**Test**

```sql
SELECT i.invoice_id, p.created_by, i.invoice_date, i.amount, CONCAT('Invoice dated ', DATEDIFF(p.po_date, i.invoice_date), ' days before ', p.po_id)
FROM audit_silver.vendor_invoices i JOIN audit_silver.purchase_orders p ON i.po_id = p.po_id WHERE i.invoice_date < p.po_date
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 57,175 rows in `vendor_invoices` | 120 | 0.210% | 14,675,577.56 | 0 |

Value is the total of the invoices.

**Limitation:** Relies on the invoice date typed from the document.

## P2P-05: PO creator and approver must differ

**Risk:** One person can commit company spend alone  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT po_id, created_by, po_date, amount, 'Created and approved by the same user' FROM audit_silver.purchase_orders WHERE created_by = approved_by
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 60,000 rows in `purchase_orders` | 90 | 0.150% | 12,517,270.34 | 0 |

Value is the total of the POs.

**Limitation:** Does not catch two people approving each other's POs.

## P2P-06: Vendor and employee bank accounts are compared

**Risk:** Employee sets up a fictitious vendor  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT v.vendor_id, u.user_id, v.created_date, COALESCE(p.paid, 0), CONCAT('Bank account matches employee ', u.user_id)
FROM audit_silver.vendors v JOIN audit_silver.users u ON v.bank_account = u.bank_account
LEFT JOIN (SELECT vendor_id, SUM(amount) AS paid FROM audit_silver.vendor_payments GROUP BY vendor_id) p ON p.vendor_id = v.vendor_id
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 2,000 rows in `vendors` | 12 | 0.600% | 37,339,924.56 | 0 |

Value is the all payments to the matched vendors.

**Limitation:** Finds exact account matches only, not shared addresses or relatives.

## P2P-07: Pay only to approved vendor accounts

**Risk:** Payment is diverted to another bank account  
**Process:** Procure-to-Pay  
**Severity:** High

**Test**

```sql
SELECT p.payment_id, p.released_by, p.payment_date, p.amount, 'Account is not in the vendor master or the approved change log'
FROM audit_silver.vendor_payments p JOIN audit_silver.vendors v ON p.vendor_id = v.vendor_id
LEFT ANTI JOIN audit_silver.vendor_bank_changes c
  ON c.vendor_id = p.vendor_id AND c.old_account = p.bank_account AND p.payment_date < c.change_date
WHERE p.bank_account <> v.bank_account
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 52,214 rows in `vendor_payments` | 40 | 0.077% | 5,507,167.72 | 0 |

Value is the total of the payments.

**Limitation:** Trusts the change log. A fraudulent change that was logged and approved would pass.

## O2C-01: Orders above the credit limit need release

**Risk:** Sales are made to customers who may not pay  
**Process:** Order-to-Cash  
**Severity:** High

**Test**

```sql
SELECT o.order_id, o.created_by, o.order_date, CAST(o.amount - c.credit_limit AS DECIMAL(18,2)), CONCAT('Order ', o.amount, ' exceeds limit ', c.credit_limit)
FROM audit_silver.sales_orders o JOIN audit_silver.customers c ON o.customer_id = c.customer_id
WHERE o.amount > c.credit_limit AND o.credit_released_by IS NULL
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 80,000 rows in `sales_orders` | 100 | 0.125% | 30,251,628.22 | 0 |

Value is the amount above the credit limit.

**Limitation:** Compares single orders with the limit, not total customer exposure.

## O2C-02: Deliveries are invoiced within 15 days

**Risk:** Revenue is lost or booked in the wrong period  
**Process:** Order-to-Cash  
**Severity:** High

**Test**

```sql
SELECT o.order_id, o.created_by, o.delivery_date, o.amount, CONCAT('Not invoiced ', DATEDIFF(DATE'2025-12-31', o.delivery_date), ' days after delivery')
FROM audit_silver.sales_orders o LEFT ANTI JOIN audit_silver.customer_invoices i ON i.order_id = o.order_id
WHERE o.delivery_date < DATE_SUB(DATE'2025-12-31', 15)
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 80,000 rows in `sales_orders` | 138 | 0.173% | 25,071,194.13 | 0 |

Value is the total of the unbilled orders.

**Limitation:** Deliveries in the last 15 days are left out, so year-end cut-off needs a separate test.

## O2C-03: Discounts above 20% need approval

**Risk:** Unapproved discounts reduce margin  
**Process:** Order-to-Cash  
**Severity:** Medium

**Test**

```sql
SELECT order_id, created_by, order_date, CAST(quantity * (list_price - sell_price) AS DECIMAL(18,2)), CONCAT(ROUND(100 * (1 - sell_price / list_price), 1), '% discount without approval')
FROM audit_silver.sales_orders WHERE sell_price < list_price * 0.8 AND discount_approved_by IS NULL
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 80,000 rows in `sales_orders` | 130 | 0.163% | 7,760,621.27 | 0 |

Value is the discount given.

**Limitation:** Assumes list prices are correct.

## TE-01: Duplicate claim check

**Risk:** Employee is reimbursed twice  
**Process:** Travel & Expense  
**Severity:** Medium

**Test**

```sql
SELECT expense_id, user_id, expense_date, amount, CONCAT('Same date, merchant and amount as ', first_id) FROM (
  SELECT *, FIRST_VALUE(expense_id) OVER w AS first_id, ROW_NUMBER() OVER w AS rn FROM audit_silver.expenses
  WINDOW w AS (PARTITION BY user_id, expense_date, merchant, amount ORDER BY expense_id)) WHERE rn > 1
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 40,130 rows in `expenses` | 130 | 0.324% | 400,709.71 | 0 |

Value is the total of the repeated claims.

**Limitation:** Misses the same expense claimed by two employees.

## TE-02: Claims above the limit need pre-approval

**Risk:** Spend exceeds policy  
**Process:** Travel & Expense  
**Severity:** Low

**Test**

```sql
SELECT expense_id, user_id, expense_date, CAST(amount - CASE category WHEN 'MEALS' THEN 3000 WHEN 'TAXI' THEN 2500 WHEN 'HOTEL' THEN 12000 WHEN 'AIRFARE' THEN 40000 END AS DECIMAL(18,2)), CONCAT(category, ' claim above the policy limit of ', CASE category WHEN 'MEALS' THEN 3000 WHEN 'TAXI' THEN 2500 WHEN 'HOTEL' THEN 12000 WHEN 'AIRFARE' THEN 40000 END)
FROM audit_silver.expenses WHERE amount > CASE category WHEN 'MEALS' THEN 3000 WHEN 'TAXI' THEN 2500 WHEN 'HOTEL' THEN 12000 WHEN 'AIRFARE' THEN 40000 END AND NOT pre_approved
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 40,130 rows in `expenses` | 180 | 0.449% | 698,782.81 | 0 |

Value is the amount above the policy limit.

**Limitation:** Uses one limit per category, with no difference by city or grade.

## TE-03: Receipt needed above INR 1,000

**Risk:** Claims are unsupported or false  
**Process:** Travel & Expense  
**Severity:** Low

**Test**

```sql
SELECT expense_id, user_id, expense_date, amount, 'No receipt attached' FROM audit_silver.expenses WHERE amount > 1000 AND NOT has_receipt
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 40,130 rows in `expenses` | 220 | 0.548% | 797,592.69 | 0 |

Value is the total of the claims.

**Limitation:** Checks that a receipt exists, not that it is genuine.

## ITGC-01: Access is removed when an employee leaves

**Risk:** Leavers can still use company systems  
**Process:** IT General Controls  
**Severity:** High

**Test**

```sql
SELECT u.user_id, u.user_id, u.termination_date, CAST(0 AS DECIMAL(18,2)), CONCAT(a.role_code, ' still active ', DATEDIFF(DATE'2025-12-31', u.termination_date), ' days after leaving')
FROM audit_silver.user_access a JOIN audit_silver.users u ON a.user_id = u.user_id
WHERE u.termination_date <= DATE'2025-12-31' AND a.revoked_date IS NULL
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 1,811 rows in `user_access` | 25 | 1.380% | n/a | 0 |

**Limitation:** Shows access was not removed, not that it was used.

## ITGC-02: Conflicting roles are kept apart

**Risk:** One person can create a vendor and pay it  
**Process:** IT General Controls  
**Severity:** High

**Test**

```sql
SELECT v.user_id, v.user_id, GREATEST(v.granted_date, p.granted_date), CAST(0 AS DECIMAL(18,2)), 'Holds VENDOR_MAINTAIN and PAYMENT_RELEASE together'
FROM audit_silver.user_access v JOIN audit_silver.user_access p ON v.user_id = p.user_id
WHERE v.role_code = 'VENDOR_MAINTAIN' AND p.role_code = 'PAYMENT_RELEASE' AND v.revoked_date IS NULL AND p.revoked_date IS NULL
```

**Result**

| Population | Exceptions | Rate | Value (INR) | False positives |
|---|---|---|---|---|
| 1,811 rows in `user_access` | 6 | 0.331% | n/a | 0 |

**Limitation:** Tests one role conflict. A real review would use a full conflict matrix.
