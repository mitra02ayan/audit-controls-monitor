# Audit Controls Monitor

Continuous Controls Monitoring for Internal Audit, built on Databricks. It tests 15 controls across a full year of ERP-style data and checks its own accuracy against known violations.

**All data is synthetic.** No real company, employee or vendor appears in it.

## Results

| Measure | Result |
|---|---|
| Data tested | 503,274 rows in 13 tables |
| Controls | 15 across Procure-to-Pay, Order-to-Cash, Travel & Expense and IT General Controls |
| Exceptions found | 1,760 |
| Planted violations found | 1,752 of 1,752 |
| False positives | 8 (precision 99.5%) |
| Alerts cut on 5 controls by refining the rules | 71% (2,091 to 600) |

**How to read the accuracy figures.** The violations were planted by the data generator, and the tests were written knowing their patterns. The scores show that the test logic works as designed. They do not predict accuracy on real company data.

## Fewer false alarms

A simple rule flags everything unusual, including items that were properly approved. Using approvals, reversals and change logs removes those.

| Control | Simple rule | Refined rule | What the refined rule uses |
|---|---|---|---|
| P2P-07 Payment to an unapproved bank account | 801 | 40 | Approved bank-change log |
| O2C-03 Discount above 20% | 430 | 130 | Discount approvals |
| TE-02 Claim above policy limit | 380 | 180 | Pre-approvals |
| O2C-01 Order above credit limit | 250 | 100 | Credit releases |
| P2P-01 Duplicate invoice | 230 | 150 | Invoice reversals |

## How it works

```mermaid
flowchart LR
  G[Data generator] --> B[Bronze<br/>raw tables]
  G --> T[Truth<br/>planted violations]
  B --> S[Silver<br/>completeness, cleaning, quality]
  S --> A[Gold<br/>15 control tests]
  A --> E[Exceptions and scorecard]
  E --> P[Accuracy scoring]
  T --> P
```

| Notebook | What it does |
|---|---|
| `01_generate_bronze` | Creates the ERP data, plants violations and near-misses, and records source control totals |
| `02_build_silver` | Agrees rows and amounts to source, cleans the data and runs 23 quality checks. Stops if any check fails |
| `03_control_tests` | Runs the 15 tests, builds the scorecard and scores the results |

The control tests never read the planted violations. Those are used only for scoring.

## Documentation

* [Risk and control matrix](docs/risk_control_matrix.md)
* [Test workpapers](docs/workpapers.md): logic, result and limitation for each control

## Run it

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Import the three files in `notebooks/` into your workspace.
3. Attach serverless compute and run them in order. The data uses a fixed seed, so you should get the same results.

## Known limits

* Red, amber and green thresholds are illustrative (above 0.30% and 0.15% of the population).
* Segregation of duties covers one role conflict, not a full matrix.
* Notebooks are run by hand. Scheduling is not set up yet.

## Next

* Power BI dashboard on the gold tables
* LLM-drafted exception summaries, checked against the facts
