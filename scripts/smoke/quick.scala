// Packaged-jar smoke (scripts/smoke/dist.sh): one broadcast hash join with the extension on and off.
spark.range(0, 2000000).selectExpr("id AS k", "id % 100 AS v").createOrReplaceTempView("dim")
spark.range(0, 20000000).selectExpr("id % 2000000 AS k").createOrReplaceTempView("fact")
val sqlText = "SELECT /*+ BROADCAST(dim) */ count(*), sum(v) FROM fact JOIN dim USING (k)"
val q = spark.sql(sqlText)
println("\nSMOKE_ON " + q.collect().mkString(","))
println("\nSMOKE_REPORT " + io.github.revhaus.enzyme.EnzymeExplain.explain(q.queryExecution.executedPlan).replace('\n', ' '))
spark.sql("SET spark.enzyme.broadcast.enabled=false")
println("\nSMOKE_OFF " + spark.sql(sqlText).collect().mkString(","))
System.exit(0)
