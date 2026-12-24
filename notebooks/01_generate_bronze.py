# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Generate bronze data
# MAGIC Synthetic ERP data for a fictional company, calendar year 2025, amounts in INR.
# MAGIC
# MAGIC * **P2P, O2C, T&E and user access** tables, loosely modelled on SAP
# MAGIC * **Violations are planted** for 15 controls and logged in `audit_truth.planted_violations`
# MAGIC * **Near-misses are planted too** (approved exceptions, reversed invoices, logged bank changes), so a careless test raises false positives
# MAGIC * `audit_bronze.control_totals` holds source row counts and amounts, for completeness checks
# MAGIC
# MAGIC Control tests must never read `audit_truth`. It is only for scoring them.

# COMMAND ----------

import numpy as np
import pandas as pd

SEED = 42
START, END = pd.Timestamp("2025-01-01"), pd.Timestamp("2025-12-31")
PO_APPROVAL_LIMIT = 500_000
EXPENSE_LIMITS = {"MEALS": 3_000, "TAXI": 2_500, "HOTEL": 12_000, "AIRFARE": 40_000}
N_USERS, N_VENDORS, N_POS = 1_500, 2_000, 60_000
N_CUSTOMERS, N_ORDERS, N_EXPENSES = 5_000, 80_000, 40_000


def ids(prefix, n, start=1):
    return np.array([f"{prefix}{i:07d}" for i in range(start, start + n)], dtype=object)


def days(values):
    return pd.to_timedelta(values, unit="D")


def generate(seed=SEED):
    rng = np.random.default_rng(seed)
    truth = []

    def plant(control_id, table, record_ids):
        truth.extend((control_id, table, r) for r in record_ids)

    def dates(n, lo=START, hi=END):
        return pd.Series(lo + days(rng.integers(0, (hi - lo).days + 1, n)))

    def accounts(n, prefix):
        return np.array([f"{prefix}{x}" for x in rng.choice(9 * 10**9, n, replace=False) + 10**9], dtype=object)

    # ---------- USERS AND ACCESS (ITGC) ----------
    # First 300 users are long-serving staff who post transactions; leavers come from the rest.
    dept = np.array(["PROCUREMENT"] * 120 + ["MANAGEMENT"] * 40 + ["MASTER_DATA"] * 20 + ["TREASURY"] * 20
                    + ["ACCOUNTS_PAYABLE"] * 50 + ["SALES_OPS"] * 50
                    + list(rng.choice(["FIELD_SALES", "ENGINEERING", "HR", "MARKETING"], N_USERS - 300)), dtype=object)
    users = pd.DataFrame({"user_id": ids("U", N_USERS), "department": dept,
                          "hire_date": dates(N_USERS, pd.Timestamp("2015-01-01"), pd.Timestamp("2024-12-01")),
                          "termination_date": pd.NaT, "bank_account": accounts(N_USERS, "E")})
    leavers = rng.choice(np.arange(300, N_USERS), 180, replace=False)
    users["termination_date"] = pd.to_datetime(users["termination_date"])
    users.loc[leavers, "termination_date"] = dates(180, hi=END - days(20)).values
    pool = {d: users.user_id[users.department == d].to_numpy() for d in users.department.unique()}

    role_map = {"PROCUREMENT": "PO_CREATE", "MANAGEMENT": "PO_APPROVE", "MASTER_DATA": "VENDOR_MAINTAIN",
                "TREASURY": "PAYMENT_RELEASE", "ACCOUNTS_PAYABLE": "INVOICE_POST", "SALES_OPS": "ORDER_CREATE"}
    base = users[["user_id", "hire_date", "termination_date"]]
    acc = pd.concat([base.assign(role_code="EMPLOYEE_SELF_SERVICE"),
                     base.assign(role_code=users.department.map(role_map)).dropna(subset=["role_code"])], ignore_index=True)
    acc["granted_date"] = acc.hire_date
    acc["revoked_date"] = acc.termination_date + days(rng.integers(0, 2, len(acc)))
    # ITGC-01: leaver still has active access
    bad = rng.choice(acc.index[acc.termination_date.notna()], 25, replace=False)
    acc.loc[bad, "revoked_date"] = pd.NaT
    bad_leavers = acc.user_id[bad].tolist()
    # ITGC-02: segregation of duties, same user can maintain vendors AND release payments
    sod = rng.choice(pool["TREASURY"], 6, replace=False)
    extra = pd.DataFrame({"user_id": sod, "role_code": "VENDOR_MAINTAIN", "granted_date": dates(6).values, "revoked_date": pd.NaT})
    # Near-miss: conflicting role was removed before the period started
    ok = rng.choice(np.setdiff1d(pool["TREASURY"], sod), 5, replace=False)
    old = pd.DataFrame({"user_id": ok, "role_code": "VENDOR_MAINTAIN", "granted_date": pd.Timestamp("2024-06-01"),
                        "revoked_date": pd.Timestamp("2024-12-15")})
    access = pd.concat([acc[["user_id", "role_code", "granted_date", "revoked_date"]], extra, old], ignore_index=True)
    access["revoked_date"] = pd.to_datetime(access["revoked_date"])
    access.insert(0, "access_id", ids("AC", len(access)))
    plant("ITGC-01", "user_access", bad_leavers)
    plant("ITGC-02", "user_access", sod)

    # ---------- VENDORS ----------
    vendors = pd.DataFrame({"vendor_id": ids("V", N_VENDORS), "vendor_name": [f"Vendor {i:04d} Pvt Ltd" for i in range(1, N_VENDORS + 1)],
                            "bank_account": accounts(N_VENDORS, "B"), "created_by": rng.choice(pool["MASTER_DATA"], N_VENDORS),
                            "created_date": dates(N_VENDORS, pd.Timestamp("2016-01-01"), pd.Timestamp("2024-12-31"))})
    vperm = rng.permutation(N_VENDORS)
    # P2P-06: vendor shares a bank account with an employee
    v6 = vperm[:12]
    vendors.loc[v6, "bank_account"] = rng.choice(users.bank_account, 12, replace=False)
    plant("P2P-06", "vendors", vendors.vendor_id[v6])
    # Near-miss: properly logged bank account changes
    vc = vperm[12:72]
    bank_changes = pd.DataFrame({"change_id": ids("BC", 60), "vendor_id": vendors.vendor_id[vc].to_numpy(),
                                 "old_account": accounts(60, "B"), "new_account": vendors.bank_account[vc].to_numpy(),
                                 "change_date": dates(60, pd.Timestamp("2025-03-01"), pd.Timestamp("2025-10-31")),
                                 "changed_by": rng.choice(pool["MASTER_DATA"], 60), "approved_by": rng.choice(pool["MANAGEMENT"], 60)})

    # ---------- PURCHASE ORDERS ----------
    qty = rng.integers(1, 200, N_POS)
    amt = np.clip(rng.lognormal(11, 1.1, N_POS), 2_000, 5_000_000)
    po = pd.DataFrame({"po_id": ids("PO", N_POS), "vendor_id": rng.choice(vendors.vendor_id, N_POS),
                       "created_by": rng.choice(pool["PROCUREMENT"], N_POS), "approved_by": rng.choice(pool["MANAGEMENT"], N_POS),
                       "po_date": dates(N_POS), "quantity": qty, "unit_price": np.round(amt / qty, 2)})
    perm = rng.permutation(N_POS)
    # P2P-05: creator approved their own PO
    p5 = perm[:90]
    po.loc[p5, "approved_by"] = po.loc[p5, "created_by"]
    plant("P2P-05", "purchase_orders", po.po_id[p5])
    # P2P-02: one purchase split into several POs, each under the approval limit
    p2, k = [], 90
    for _ in range(60):
        n = int(rng.integers(3, 5)); g = perm[k:k + n]; k += n; p2.extend(g)
        po.loc[g, "vendor_id"] = po.vendor_id[g[0]]
        po.loc[g, "created_by"] = po.created_by[g[0]]
        po.loc[g, "po_date"] = (START + days(int(rng.integers(0, 330))) + days(rng.integers(0, 3, n)))
        po.loc[g, "unit_price"] = np.round(PO_APPROVAL_LIMIT * rng.uniform(.55, .97, n) / po.quantity[g], 2)
    plant("P2P-02", "purchase_orders", po.po_id[p2])
    po["amount"] = np.round(po.quantity * po.unit_price, 2)

    # ---------- GOODS RECEIPTS ----------
    gr = po[["po_id", "quantity", "po_date"]].copy()
    gr["gr_date"] = gr.po_date + days(rng.integers(3, 31, len(gr)))
    gr = gr[gr.gr_date <= END].reset_index(drop=True)
    gr.insert(0, "gr_id", ids("GR", len(gr)))
    gr = gr[["gr_id", "po_id", "gr_date", "quantity"]]

    # ---------- VENDOR INVOICES ----------
    inv = gr.merge(po[["po_id", "vendor_id", "unit_price", "po_date"]], on="po_id")
    inv["invoice_date"] = inv.gr_date + days(rng.integers(0, 6, len(inv)))
    inv["posting_date"] = inv.invoice_date + days(rng.integers(0, 6, len(inv)))
    inv = inv[inv.posting_date <= END].reset_index(drop=True)
    n = len(inv)
    # Near-miss: 10% of invoices have small price differences, inside the 5% tolerance
    var = np.where(rng.random(n) < .10, rng.uniform(-.04, .04, n), 0)
    iperm = rng.permutation(n)
    i3, i4 = iperm[:200], iperm[200:]
    # P2P-03: billed well above what was ordered and received
    var[i3] = rng.uniform(.08, .40, 200)
    inv["amount"] = np.round(inv.quantity * inv.unit_price * (1 + var), 2)
    # P2P-04: invoice dated before the PO existed
    i4 = i4[(inv.po_date[i4] >= pd.Timestamp("2025-02-01")).to_numpy()][:120]
    inv.loc[i4, "invoice_date"] = (inv.po_date[i4] - days(rng.integers(1, 21, 120))).values
    inv.insert(0, "invoice_id", ids("IN", n))
    inv["invoice_ref"] = [f"INV-{x:06d}" for x in rng.permutation(900_000)[:n]]
    inv["status"] = "POSTED"
    plant("P2P-03", "vendor_invoices", inv.invoice_id[i3])
    plant("P2P-04", "vendor_invoices", inv.invoice_id[i4])
    cols = ["invoice_id", "invoice_ref", "vendor_id", "po_id", "invoice_date", "posting_date", "amount", "status"]
    clean = np.setdiff1d(np.arange(n), np.concatenate([i3, i4]))
    early = clean[(inv.posting_date[clean] < pd.Timestamp("2025-10-01")).to_numpy()]
    pick = rng.choice(early, 230, replace=False)
    inv = inv[cols]
    # P2P-01: same invoice entered twice, often with the reference typed differently
    dup = inv.loc[pick[:150]].copy()
    dup["invoice_id"] = ids("IN", 150, n + 1)
    dup["posting_date"] = dup.posting_date + days(rng.integers(5, 61, 150))
    style = rng.integers(0, 4, 150)
    dup["invoice_ref"] = [[r, r.replace("-", ""), r.lower(), r.replace("-", " ") + " "][s] for r, s in zip(dup.invoice_ref, style)]
    plant("P2P-01", "vendor_invoices", dup.invoice_id)
    # Near-miss: invoice reversed, then correctly posted again
    rep = inv.loc[pick[150:]].copy()
    rep["invoice_id"] = ids("IN", 80, n + 151)
    rep["posting_date"] = rep.posting_date + days(rng.integers(1, 15, 80))
    inv.loc[pick[150:], "status"] = "REVERSED"
    # Near-miss: monthly rent, same vendor and amount but different references, no PO needed
    rv = np.repeat(vendors.vendor_id[vperm[100:140]].to_numpy(), 12)
    rd = np.tile(pd.date_range("2025-01-05", periods=12, freq="MS") + days(4), 40)
    rent = pd.DataFrame({"invoice_id": ids("IN", 480, n + 231), "invoice_ref": [f"RENT-{v[-4:]}-{pd.Timestamp(d):%m}" for v, d in zip(rv, rd)],
                         "vendor_id": rv, "po_id": None, "invoice_date": rd, "posting_date": rd,
                         "amount": np.repeat(np.round(rng.uniform(40_000, 300_000, 40), 2), 12), "status": "POSTED"})
    inv = pd.concat([inv, dup, rep, rent], ignore_index=True)
    inv["entered_by"] = rng.choice(pool["ACCOUNTS_PAYABLE"], len(inv))

    # ---------- VENDOR PAYMENTS ----------
    pay = inv.loc[inv.status == "POSTED", ["invoice_id", "vendor_id", "posting_date", "amount"]].copy()
    pay["payment_date"] = pay.posting_date + days(rng.integers(20, 41, len(pay)))
    pay = pay[pay.payment_date <= END].reset_index(drop=True)
    pay = pay.merge(vendors[["vendor_id", "bank_account"]], on="vendor_id").merge(
        bank_changes[["vendor_id", "old_account", "change_date"]], on="vendor_id", how="left")
    pay["bank_account"] = np.where(pay.payment_date < pay.change_date, pay.old_account, pay.bank_account)
    pay.insert(0, "payment_id", ids("PY", len(pay)))
    # P2P-07: paid to an account that was never approved for the vendor
    p7 = rng.choice(pay.index[pay.change_date.isna()], 40, replace=False)
    pay.loc[p7, "bank_account"] = accounts(40, "X")
    plant("P2P-07", "vendor_payments", pay.payment_id[p7])
    pay["released_by"] = rng.choice(pool["TREASURY"], len(pay))
    pay = pay[["payment_id", "invoice_id", "vendor_id", "payment_date", "amount", "bank_account", "released_by"]]

    # ---------- ORDER TO CASH ----------
    cust = pd.DataFrame({"customer_id": ids("C", N_CUSTOMERS), "customer_name": [f"Customer {i:04d}" for i in range(1, N_CUSTOMERS + 1)],
                         "credit_limit": rng.choice([100_000, 250_000, 500_000, 1_000_000], N_CUSTOMERS), "payment_terms_days": rng.choice([15, 30, 45], N_CUSTOMERS)})
    so = pd.DataFrame({"order_id": ids("SO", N_ORDERS), "customer_id": rng.choice(cust.customer_id, N_ORDERS), "order_date": dates(N_ORDERS),
                       "created_by": rng.choice(pool["SALES_OPS"], N_ORDERS), "quantity": rng.integers(1, 100, N_ORDERS)}).merge(cust, on="customer_id")
    share = rng.uniform(.02, .80, N_ORDERS)
    disc = np.where(rng.random(N_ORDERS) < .3, rng.uniform(0, .18, N_ORDERS), 0)
    s = rng.permutation(N_ORDERS); o1, o1ok, o3, o3ok, o2 = s[:100], s[100:250], s[250:380], s[380:680], s[680:830]
    share[np.r_[o1, o1ok]] = rng.uniform(1.25, 2.0, 250)
    disc[np.r_[o3, o3ok]] = rng.uniform(.22, .50, 430)
    so["list_price"] = np.round(so.credit_limit * share / so.quantity, 2)
    so["sell_price"] = np.round(so.list_price * (1 - disc), 2)
    so["amount"] = np.round(so.quantity * so.sell_price, 2)
    so["credit_released_by"] = None; so["discount_approved_by"] = None
    # O2C-01: above credit limit without release.  O2C-03: discount over 20% without approval.
    so.loc[o1ok, "credit_released_by"] = rng.choice(pool["MANAGEMENT"], 150)      # near-miss: released
    so.loc[o3ok, "discount_approved_by"] = rng.choice(pool["MANAGEMENT"], 300)    # near-miss: approved
    plant("O2C-01", "sales_orders", so.order_id[o1])
    plant("O2C-03", "sales_orders", so.order_id[o3])
    so["delivery_date"] = so.order_date + days(rng.integers(1, 15, N_ORDERS))
    so.loc[so.delivery_date > END, "delivery_date"] = pd.NaT
    ci = so[so.delivery_date.notna()].copy()
    ci["invoice_date"] = ci.delivery_date + days(rng.integers(0, 11, len(ci)))
    # O2C-02: delivered but never invoiced (late-December deliveries not yet billed are near-misses)
    o2 = [i for i in o2 if pd.notna(so.delivery_date[i]) and so.delivery_date[i] <= END - days(31)]
    plant("O2C-02", "sales_orders", so.order_id[o2])
    ci = ci.drop(index=o2); ci = ci[ci.invoice_date <= END].reset_index(drop=True)
    ci.insert(0, "customer_invoice_id", ids("CI", len(ci)))
    rc = ci.copy()
    rc["receipt_date"] = rc.invoice_date + days(np.maximum(1, rc.payment_terms_days + rng.integers(-10, 26, len(rc))))
    rc = rc[rc.receipt_date <= END].reset_index(drop=True)
    rc.insert(0, "receipt_id", ids("RC", len(rc)))
    so = so[["order_id", "customer_id", "order_date", "delivery_date", "quantity", "list_price", "sell_price", "amount", "created_by",
             "credit_released_by", "discount_approved_by"]]

    # ---------- TRAVEL AND EXPENSE ----------
    staff = users.user_id[(users.termination_date.isna())].to_numpy()
    cat = rng.choice(list(EXPENSE_LIMITS), N_EXPENSES, p=[.45, .35, .15, .05])
    lim = pd.Series(cat).map(EXPENSE_LIMITS).to_numpy()
    ex = pd.DataFrame({"expense_id": ids("EX", N_EXPENSES), "user_id": rng.choice(staff, N_EXPENSES), "expense_date": dates(N_EXPENSES), "category": cat,
                       "merchant": [f"Merchant {x:03d}" for x in rng.integers(1, 400, N_EXPENSES)], "amount": np.round(lim * rng.uniform(.05, .98, N_EXPENSES), 2)})
    ex["has_receipt"] = True; ex["pre_approved"] = False
    # Near-miss: small claims (INR 1,000 or less) do not need a receipt
    ex.loc[(ex.amount <= 1_000) & (rng.random(N_EXPENSES) < .4), "has_receipt"] = False
    e = rng.permutation(N_EXPENSES); t2, t2ok, rest = e[:180], e[180:380], e[380:]
    # TE-02: above policy limit without pre-approval
    ex.loc[e[:380], "amount"] = np.round(lim[e[:380]] * rng.uniform(1.1, 2.5, 380), 2)
    ex.loc[e[:380], "has_receipt"] = True
    ex.loc[t2ok, "pre_approved"] = True
    # TE-03: claim above INR 1,000 with no receipt
    t3 = rest[(ex.amount[rest] > 1_000).to_numpy()][:220]
    ex.loc[t3, "has_receipt"] = False
    # TE-01: same claim submitted twice
    t1 = np.setdiff1d(rest, t3)[:]
    t1 = rng.choice(t1, 130, replace=False)
    d = ex.loc[t1].copy(); d["expense_id"] = ids("EX", 130, N_EXPENSES + 1)
    plant("TE-01", "expenses", d.expense_id); plant("TE-02", "expenses", ex.expense_id[t2]); plant("TE-03", "expenses", ex.expense_id[t3])
    ex = pd.concat([ex, d], ignore_index=True)

    tables = {"users": users, "user_access": access, "vendors": vendors, "vendor_bank_changes": bank_changes, "purchase_orders": po,
              "goods_receipts": gr, "vendor_invoices": inv, "vendor_payments": pay, "customers": cust, "sales_orders": so,
              "customer_invoices": ci[["customer_invoice_id", "order_id", "customer_id", "invoice_date", "amount"]],
              "customer_receipts": rc[["receipt_id", "customer_invoice_id", "customer_id", "receipt_date", "amount"]], "expenses": ex}
    # Shuffle so planted rows are not sitting together at the end of a table
    tables = {t: f.sample(frac=1, random_state=seed).reset_index(drop=True) for t, f in tables.items()}
    totals = pd.DataFrame([(t, len(f), round(float(f["amount"].sum()), 2) if "amount" in f else None) for t, f in tables.items()],
                          columns=["table_name", "source_row_count", "source_total_amount"])
    return tables, totals, pd.DataFrame(truth, columns=["control_id", "table_name", "record_id"])

# COMMAND ----------

tables, totals, truth = generate()
print(f"{totals.source_row_count.sum():,} rows in {len(tables)} tables, {len(truth):,} planted violations")

# COMMAND ----------

from pyspark.sql import functions as F

for s in ["audit_bronze", "audit_silver", "audit_gold", "audit_truth"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{s}")


def save(frame, name):
    sdf = spark.createDataFrame(frame)
    for c in frame.select_dtypes("datetime").columns:
        sdf = sdf.withColumn(c, F.to_date(c))
    sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"workspace.{name}")


for name, frame in tables.items():
    save(frame, f"audit_bronze.{name}")
save(totals, "audit_bronze.control_totals")
save(truth, "audit_truth.planted_violations")

# COMMAND ----------

# Check: every table must show OK
rows = [(r.table_name, r.source_row_count, spark.table(f"workspace.audit_bronze.{r.table_name}").count()) for r in totals.itertuples()]
check = pd.DataFrame(rows, columns=["table_name", "source_rows", "loaded_rows"])
check["result"] = np.where(check.source_rows == check.loaded_rows, "OK", "MISMATCH")
display(check)
display(truth.groupby("control_id").size().reset_index(name="planted"))
