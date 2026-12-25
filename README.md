# Audit Controls Monitor

Continuous Controls Monitoring for Internal Audit, built on Databricks. It tests 15 controls across a full year of ERP-style data and checks its own accuracy against known violations.

**All data is synthetic.** No real company, employee or vendor appears in it.

![Dashboard with exceptions by control, by month, and alerts before and after refining the rules](docs/dashboard.png)

## Results

| Measure | Result |
|---|---|
| Data tested | 503,274 rows in 13 tables |
| Controls | 15 across Procure-to-Pay, Order-to-Cash, Travel & Expense and IT General Controls |
| Exceptions found | 1,760 |
| Planted violations found | 1,752 of 1,752 |
| False positives | 8 (precision 99.5%) |
| Alerts cut on 5 controls by refining the rules | 71% (2,091 to 600) |
| LLM-drafted findings that passed the fact checks | 15 of 15 |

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

## GenAI findings with fact checks

An LLM (Llama 3.3 70B, hosted by Databricks) drafts one finding per control. It gets the figures from the gold tables and never calculates anything. Code then checks each draft for invented numbers, figures in the wrong place, accusing words, missing facts and length.

To test the checker, errors were put into the 15 good drafts, one at a time:

| Error added | Caught |
|---|---|
| Wrong exception count | 15 of 15 |
| Invented figure | 15 of 15 |
| Two correct figures swapped | 15 of 15 |
| Wrong department | 15 of 15 |
| Accusation of fraud | 15 of 15 |
| Wrong conclusion ("the control is working well") | **0 of 15** |

The first version of the checker caught only 1 of 15 swapped figures, so a check on where each figure appears was added.

The last row is a real gap. The checker can test facts but not judgement, which is why every draft stays marked for human review. The suggested follow-up actions are also fairly generic and need an auditor's input.

## How it works

```mermaid
flowchart LR
  G[Data generator] --> B[Bronze<br/>raw tables]
  G --> T[Truth<br/>planted violations]
  B --> S[Silver<br/>completeness, cleaning, quality]
  S --> A[Gold<br/>15 control tests]
  A --> E[Exceptions and scorecard]
  E --> D[Dashboard]
  E --> P[Accuracy scoring]
  E --> L[LLM drafts] --> K[Fact checks] --> H[Human review]
  T --> P
```

| Notebook | What it does |
|---|---|
| `00_run_monitoring` | Runs 02 to 04 in order, saves each run to a history table and shows what changed since the last one |
| `01_generate_bronze` | Creates the ERP data, plants violations and near-misses, and records source control totals |
| `02_build_silver` | Agrees rows and amounts to source, cleans the data and runs 23 quality checks. Stops if any check fails |
| `03_control_tests` | Runs the 15 tests, builds the scorecard and scores the results |
| `04_genai_findings` | Drafts findings with an LLM, checks them against the facts and tests the checker |

The control tests never read the planted violations. Those are used only for scoring.

## Documentation

* [Risk and control matrix](docs/risk_control_matrix.md)
* [Test workpapers](docs/workpapers.md): logic, result and limitation for each control

## Run it

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. In your workspace, choose Create > Git folder and paste this repo's address.
3. Run `01_generate_bronze` once, then `00_run_monitoring`. The data uses a fixed seed, so notebooks 01 to 03 should give the same results. LLM wording in 04 can vary.
4. Open `dashboard/audit_controls_monitor`.

## Known limits

* Red, amber and green thresholds are illustrative (above 0.30% and 0.15% of the population).
* Segregation of duties covers one role conflict, not a full matrix.
* `00_run_monitoring` can be scheduled, but no schedule is set. The data is fixed, so repeat runs show no change.
* The total value of exceptions adds different things together, such as whole invoices and amounts over a limit. It is not an estimate of loss.

## Next

* Power BI report on the gold tables
