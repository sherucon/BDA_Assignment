# Student Performance Analysis with Spark RDDs

A small Scala application for Assignment 1. It creates Student objects, converts them to an RDD, and performs the requested analysis.

## Run

Install Java and sbt, then run `sbt run` from this folder. To keep the Spark UI open to inspect the DAG, run `sbt "run --keep-ui"`. The example uses Spark 3.5.1, Scala 2.12.18, and a local Spark master.

## Transformations and actions

`filter`, `map`, and `reduceByKey` are transformations: they describe new RDDs. Spark evaluates them lazily when an action needs a result. `collect`, `count`, `sum`, and `reduce` are actions that run the required work and return results.

The program prints `toDebugString` for the department-count RDD to show its lineage and dependencies. The Spark web UI also displays the jobs and stages created by actions while the program runs.

## How Spark distributes work

The student RDD has three partitions. Spark schedules work on each partition as a task, allowing partitions to be processed in parallel. For department totals, `reduceByKey` brings values with the same department key together, which requires a shuffle between partitions. In a cluster, the driver coordinates tasks and executors process partitions on worker machines. This example uses local cores to demonstrate the same RDD operations on one machine.
