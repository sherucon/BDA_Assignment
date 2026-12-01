# Assignment 2 · Retail sales

The CSV has all seven required fields, with anonymized product IDs and seller locations. Its 213 transactions are drawn from the public [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). The program parses quantity, unit price and purchase date into typed columns. Eleven of the 213 transaction rows had missing categories. The analysis uses the 202 valid rows. Revenue is calculated in BRL as quantity × unit price, and the high-value filter converts the resulting transaction totals to INR using the purchase-date exchange rate.

Health and beauty led category revenue at BRL 2,316.60, and São Paulo (SP) led seller-location revenue at BRL 7,095.21. Six transactions exceeded ₹10,000. The product ranking uses units sold, with product ID as the tie-breaker. The [console output](evidence/output.txt) includes the individual transaction amounts, complete location and category totals, top products, high-value transactions and query plans.

The [SQL overview](evidence/spark-ui.png), [job DAG](evidence/spark-dag.png) and [SQL execution graph](evidence/spark-sql-plan.png) come from the live Spark UI. The SQL graph shows the CSV scan, filter, partial aggregation, exchange and final aggregation. The job DAG shows a skipped shuffle-producing stage because an earlier job for the same query had already produced its shuffle output.

The query demonstrated in the execution plan filters to sellers in São Paulo (SP) and groups by category. Spark builds a logical plan as these operations are defined. `explain(True)` displays the parsed, analyzed, optimized and physical plans. `show` triggers the execution. Catalyst can push filters below projections and prune unused columns. The physical plan uses partial aggregation, a shuffle exchange on the grouping key, and final aggregation.

Both APIs aggregate the same valid sales transactions by category. The RDD starts from a projection of the cleaned DataFrame, maps rows to category–amount pairs and combines decimal amounts with `reduceByKey`. The DataFrame expresses the corresponding aggregation with `groupBy` and `sum`. The program checks that the totals agree for all 34 categories. This comparison illustrates how the same computation is expressed and planned in each API.

| Aspect | RDD | DataFrame |
|---|---|---|
| Representation | Partitioned objects and key-value pairs | Partitioned rows with named, typed columns |
| Operations | Python functions applied to the sales rows and key-value pairs | Column expressions and relational operations |
| Planning | Spark uses partition dependencies to schedule stages and tasks | Catalyst uses column and expression information to optimize the relational plan before Spark schedules stages and tasks |
| Aggregation | `reduceByKey` combines amounts locally and shuffles by category | The physical plan partially aggregates, exchanges rows by category and combines the partial results |

## Reference

- [Apache Spark SQL and DataFrames](https://spark.apache.org/sql/)
