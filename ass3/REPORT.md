# Assignment 3 · Diabetes classification

The public [Pima Indians Diabetes dataset](https://raw.githubusercontent.com/jbrownlee/Datasets/master/pima-indians-diabetes.data.csv) supplies the 768 records in `diabetes.csv`. The target is `Outcome` (0 or 1). Inputs are pregnancies, glucose, blood pressure, skin thickness, insulin, BMI, diabetes pedigree function and age. Zero values in the five physiological measurement columns are treated as missing. Zero pregnancies remains valid. Unparseable, negative and non-finite inputs are also treated as missing, along with zero age. Rows with missing or invalid labels are excluded.

The first three source records are reserved for the new-patient scoring example. The seed-42 split assigns approximately 80% of the remaining cohort to training and 20% to testing. Each pipeline fits median imputation on the training data, assembles the eight inputs with `VectorAssembler`, applies `StandardScaler`, and fits a classifier. The program evaluates logistic regression, decision tree and random forest on the held-out rows. Precision, recall and F1 are weighted by class support. The winning model is selected by unrounded weighted F1 and scores three example patients through the same fitted preprocessing and classifier stages. The reported probabilities follow the class order [0, 1].

The actual split contained 642 training rows and 123 test rows.

| Model | Accuracy | Weighted precision | Weighted recall | Weighted F1 |
|---|---:|---:|---:|---:|
| Logistic regression | 0.8211 | 0.8182 | 0.8211 | 0.8156 |
| Decision tree | 0.7073 | 0.6981 | 0.7073 | 0.7009 |
| Random forest | 0.7724 | 0.7665 | 0.7724 | 0.7674 |

Logistic regression had the highest weighted F1 on this held-out split, about 4.8 percentage points ahead of random forest. The model ranking reflects this particular split. The modeling cohort contains 499 class-0 and 266 class-1 records, so weighted metrics give more influence to class 0.

Logistic regression scored the reserved records in [new_patients.csv](new_patients.csv). Class 1 indicates a positive model prediction.

| Example patient | Predicted class | Estimated probability of class 1 |
|---|---:|---:|
| P001 | 1 | 0.7144 |
| P002 | 0 | 0.0439 |
| P003 | 1 | 0.7711 |

The [MLlib output](evidence/output.txt) includes the missing-value counts, schema, class balance, comparison table and full prediction vectors.

Spark MLlib uses partitioned DataFrames, so preprocessing and model algorithms can distribute work over partitions. For example, workers process feature rows and compute local statistics that Spark combines across partitions. Training coordination and data exchange depend on the algorithm. A fitted pipeline applies the same transformations in the same order when scoring new records.

## Reference

- [Apache Spark MLlib Guide](https://spark.apache.org/docs/latest/ml-guide)
