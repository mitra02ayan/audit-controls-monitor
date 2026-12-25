# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - GenAI audit findings, checked against the facts
# MAGIC An LLM drafts one audit finding per control. Code then checks every draft before a person sees it.
# MAGIC
# MAGIC 1. **Facts** come from the gold tables. The LLM never calculates anything.
# MAGIC 2. **Accuracy checks:** every number must be in the facts, the key figures must be in the right place, and nobody may be accused.
# MAGIC 3. **Completeness checks:** the control, key figures and department must be there, within the word limit.
# MAGIC 4. **The checker is tested** by putting errors into good drafts and counting how many it catches.
# MAGIC
# MAGIC Drafts that pass are still marked for human review. The checks cannot judge whether a conclusion is right, and the last test shows that.

# COMMAND ----------

import json, re
import pandas as pd

spark.sql("USE CATALOG workspace")

facts = {}
rows = spark.sql("""
WITH d AS (SELECT control_id, owner_department, COUNT(*) AS n, ROW_NUMBER() OVER (PARTITION BY control_id ORDER BY COUNT(*) DESC, owner_department) AS rn
           FROM audit_gold.exceptions GROUP BY control_id, owner_department)
SELECT s.*, r.risk, d.owner_department, d.n AS department_exceptions
FROM audit_gold.control_scorecard s JOIN audit_gold.risk_control_matrix r ON s.control_id = r.control_id
JOIN d ON d.control_id = s.control_id AND d.rn = 1 ORDER BY s.control_id""").collect()
for r in rows:
    f = {"control_id": r.control_id, "process": r.process, "control": r.control, "risk": r.risk, "severity": r.severity,
         "period": "1 January to 31 December 2025", "records_tested": f"{r.population:,}", "exceptions": f"{r.exceptions:,}",
         "exception_rate": f"{r.exception_rate_pct}%", "department_with_most_exceptions": r.owner_department.replace("_", " ").title().replace("Hr", "HR"),
         "exceptions_in_that_department": f"{r.department_exceptions:,}"}
    if r.exception_value > 0:
        f["exception_value"] = f"INR {round(r.exception_value):,}"
    facts[r.control_id] = f
print(json.dumps(facts["P2P-01"], indent=2))

# COMMAND ----------

WORD_LIMIT = 90
PROMPT = f"""You are drafting an internal audit finding for a reviewer. Write one paragraph of at most {WORD_LIMIT} words, with no heading or list.

Cover these points in order:
1. The control that was tested, using its name exactly as written in "control", and the risk it addresses.
2. The number of exceptions, the number of records tested, the exception rate, and the exception value if one is given.
3. The department with the most exceptions.
4. One specific follow-up action that fits this control, with no numbers in it.

Rules:
- Use only the facts below. Copy every number exactly as written. Do not round, convert, add up or estimate.
- Exceptions are items to follow up, not proof of wrongdoing. Do not accuse anyone, and do not state a cause.

Facts:
"""

# Use the first hosted model that answers
MODELS = ["system.ai.meta-llama-3-3-70b-instruct", "databricks-meta-llama-3-3-70b-instruct", "system.ai.llama-4-maverick", "databricks-llama-4-maverick"]
MODEL = None
for m in MODELS:
    try:
        spark.sql(f"SELECT ai_query('{m}', 'Reply with OK') AS r").collect()
        MODEL = m
        break
    except Exception as e:
        print(f"{m}: {str(e)[:150]}")
assert MODEL, "No hosted model answered"
print("Model:", MODEL)

# COMMAND ----------

requests = [(c, PROMPT + json.dumps(f, indent=2)) for c, f in facts.items()]
spark.createDataFrame(requests, "control_id string, request string").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("audit_gold.genai_requests")
spark.sql(f"""
CREATE OR REPLACE TABLE audit_gold.genai_drafts AS
SELECT control_id, '{MODEL}' AS model, current_timestamp() AS created_at,
       ai_query('{MODEL}', request, modelParameters => named_struct('max_tokens', 400, 'temperature', 0.0)) AS draft
FROM audit_gold.genai_requests""")

# COMMAND ----------

NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
ACCUSING = re.compile(r"\b(fraud\w*|theft|stole\w*|steal\w*|guilty|criminal\w*|embezzl\w*|deliberate\w*|intentional\w*|misconduct|collu\w+)\b", re.I)


def numbers(text):
    text = re.sub(r"\b(?:P2P|O2C|TE|ITGC)-\d+\b", " ", text)       # control IDs are not figures
    text = re.sub(r"(?m)^\s*\d+[.)]\s", " ", text)                  # nor are list markers
    return {float(n.replace(",", "")) for n in NUMBER.findall(text)}


def in_place(figure, word, draft):
    """True if the figure is followed by its word, such as '150 exceptions' or '57,175 records'."""
    return re.search(rf"(?<![\d,.]){re.escape(figure)}\s+(?:\w+\s+){{0,2}}{word}", draft, re.I) is not None


def check(draft, f):
    """Returns two lists: accuracy problems and completeness problems. Two empty lists mean the draft passed."""
    accuracy, missing, low = [], [], draft.lower()
    invented = numbers(draft) - numbers(json.dumps(f))
    if invented:
        accuracy.append("number not in the facts: " + ", ".join(f"{n:,g}" for n in sorted(invented)))
    if not (in_place(f["exceptions"], "exception", draft) and in_place(f["records_tested"], "record", draft)):
        accuracy.append("key figure in the wrong place")
    if ACCUSING.search(draft):
        accuracy.append("accusing word: " + ACCUSING.search(draft).group().lower())
    for key in ["exceptions", "records_tested", "exception_rate", "exception_value"]:
        if key in f and not numbers(f[key]) <= numbers(draft):
            missing.append(key)
    for key in ["control", "department_with_most_exceptions"]:
        if f[key].lower() not in low:
            missing.append(key)
    if len(draft.split()) > WORD_LIMIT:
        missing.append("over the word limit")
    return accuracy, missing

# COMMAND ----------

drafts = spark.table("audit_gold.genai_drafts").toPandas()
results = [check(d, facts[c]) for c, d in zip(drafts.control_id, drafts.draft)]
drafts["accuracy_problems"] = ["; ".join(r[0]) for r in results]
drafts["completeness_problems"] = ["; ".join(r[1]) for r in results]
drafts["passed"] = (drafts.accuracy_problems == "") & (drafts.completeness_problems == "")
drafts["words"] = drafts.draft.str.split().str.len()
drafts["status"] = drafts.passed.map({True: "DRAFT - human review needed", False: "REJECTED - rewrite needed"})
drafts = drafts.sort_values("control_id")
spark.createDataFrame(drafts).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("audit_gold.genai_findings")
for r in drafts.itertuples():
    print(f"{r.control_id} | {r.words} words | accuracy: {r.accuracy_problems or 'ok'} | completeness: {r.completeness_problems or 'ok'}\n{r.draft}\n")

# COMMAND ----------

# Test the checker: put one error at a time into each good draft. All should be rejected except the wrong conclusion, a known gap.
def break_count(d, f):
    return d.replace(f["exceptions"], f"{int(f['exceptions'].replace(',', '')) + 7:,}")

def swap(d, f):  # both numbers are real but in the wrong place
    return d.replace(f["exceptions"], "@@").replace(f["records_tested"], f["exceptions"]).replace("@@", f["records_tested"])


ERRORS = {"wrong exception count": break_count,
          "invented figure": lambda d, f: d + " A further 4,321 records may be affected.",
          "wrong department": lambda d, f: re.sub(re.escape(f["department_with_most_exceptions"]), "Legal", d, flags=re.I),
          "swapped figures": swap,
          "accusation": lambda d, f: d + " This appears to be deliberate fraud.",
          "wrong conclusion (known gap)": lambda d, f: d + " Overall, the control is working well."}
good = drafts[drafts.passed]
caught = [(name, any(check(fn(d, facts[c]), facts[c]))) for name, fn in ERRORS.items() for c, d in zip(good.control_id, good.draft)]
tested = pd.DataFrame(caught, columns=["error_type", "caught"]).groupby("error_type").caught.agg(["size", "sum"]).reset_index()
tested.columns = ["error_type", "planted", "caught"]
spark.createDataFrame(tested).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("audit_gold.genai_checker_test")
display(tested)

# COMMAND ----------

print(f"{drafts.passed.sum()} of {len(drafts)} drafts passed every check")
gap = tested.error_type.str.contains("known gap")
print(f"Checker test: {tested.caught[~gap].sum()} of {tested.planted[~gap].sum()} planted errors caught, plus {tested.caught[gap].sum()} of {tested.planted[gap].sum()} wrong conclusions")
print("Model:", MODEL)
