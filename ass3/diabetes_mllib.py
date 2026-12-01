from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, VectorAssembler, StandardScaler
from pyspark.ml.classification import (LogisticRegression, DecisionTreeClassifier,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

spark = SparkSession.builder.appName("DiabetesMLlib").master("local[2]").config("spark.sql.shuffle.partitions", 4).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(str(Path(__file__).with_name("diabetes.csv")), header=True)

zero_cols = {"Glucose", "BloodPressure", "SkinThickness", "Insulin", "BMI"}
feature_cols = [c for c in df.columns if c != "Outcome"]
new_patients = spark.read.csv(str(Path(__file__).with_name("new_patients.csv")), header=True)

# Reserve these records before cleaning or splitting the modeling cohort.
df = df.join(new_patients.select(*feature_cols), feature_cols, "left_anti")

def clean_features(frame):
    for column in feature_cols:
        value = F.col(column)
        invalid = F.isnan(value) | (value < 0) | (value == float("inf"))
        if column in zero_cols or column == "Age":
            invalid = invalid | (value == 0)
        frame = frame.withColumn(column, F.when(~invalid, value))
    return frame

for column in df.columns:
    df = df.withColumn(column, F.expr(f"try_cast(`{column}` as double)"))
df = clean_features(df)
df = df.withColumn("Outcome", F.when(F.col("Outcome").isin(0.0, 1.0), F.col("Outcome")))
print("== Missing or invalid counts after standardizing to null ==")
df.select([F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in df.columns]).show()
df = df.dropna(subset=["Outcome"])
df.printSchema()

print("== Class balance ==")
df.groupBy("Outcome").count().show()

imputer = Imputer(inputCols=feature_cols, outputCols=feature_cols, strategy="median")
assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
scaler = StandardScaler(inputCol="raw_features", outputCol="features",
                        withMean=True, withStd=True)

models = {
    "Logistic Regression": LogisticRegression(featuresCol="features", labelCol="Outcome", maxIter=100),
    "Decision Tree": DecisionTreeClassifier(featuresCol="features", labelCol="Outcome", maxDepth=5, seed=42),
    "Random Forest": RandomForestClassifier(featuresCol="features", labelCol="Outcome",
                                            numTrees=100, maxDepth=5, seed=42),
}

train, test = df.randomSplit([0.8, 0.2], seed=42)
print("Train rows:", train.count(), " Test rows:", test.count())

metrics = {"accuracy": "accuracy", "precision": "weightedPrecision",
           "recall": "weightedRecall", "f1": "f1"}

def evaluate(preds):
    return {n: MulticlassClassificationEvaluator(
                labelCol="Outcome", predictionCol="prediction", metricName=m).evaluate(preds)
            for n, m in metrics.items()}

results, fitted = {}, {}
for name, clf in models.items():
    model = Pipeline(stages=[imputer, assembler, scaler, clf]).fit(train)
    fitted[name] = model
    results[name] = evaluate(model.transform(test))

print("\n== Performance comparison ==")
print(f"{'Model':22}{'Accuracy':>10}{'Precision':>11}{'Recall':>9}{'F1':>9}")
for name, r in results.items():
    print(f"{name:22}{r['accuracy']:>10.4f}{r['precision']:>11.4f}{r['recall']:>9.4f}{r['f1']:>9.4f}")

best = max(results, key=lambda k: results[k]["f1"])
print("\nBest model (by F1):", best, results[best])

for column in feature_cols:
    new_patients = new_patients.withColumn(column, F.expr(f"try_cast(`{column}` as double)"))
new_patients = clean_features(new_patients)

print("\n== Predictions for new patients ==")
(fitted[best].transform(new_patients)
    .select("PatientID", "probability", F.col("prediction").alias("Predicted_Outcome"))
    .orderBy("PatientID")
    .show(truncate=False))
spark.stop()
