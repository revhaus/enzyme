---
name: Bug report
about: Wrong results, a failure, or a fallback you did not expect
labels: bug
---

**What happened**

**Versions**
- Enzyme artifact and version (e.g. `enzyme-spark4.1_2.13:0.1.0`):
- Spark version and distribution (open source / vendor):
- Java version:
- Deploy mode (local / standalone / YARN / Kubernetes):

**The query or a minimal reproduction**

**The Enzyme report** (the `== Extended Information (Enzyme) ==` block of `EXPLAIN` on Spark 4, or
`EnzymeExplain.explain(df.queryExecution.executedPlan)` on Spark 3.5, after the query ran)

**Does it happen with `spark.enzyme.broadcast.enabled=false`?**
