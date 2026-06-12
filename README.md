# Airflow Data Quality Checks: Titanic Dataset

## Overview

This project implements automated data quality checks in an Apache Airflow DAG using a publicly available Titanic passenger dataset.

The DAG simulates a data ingestion process, prepares both a valid dataset and an intentionally corrupted dataset, and applies validation checks using `PythonOperator` and `pandas`.

## Files

```text
.
├── dags/
│   └── data_quality_dag.py
├── validation_report.txt
├── requirements.txt
└── README.md
```

## Dataset

Public dataset:

```text
https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv
```

## Data Quality Checks

The DAG includes five checks:

1. Schema and row count validation
2. Critical non-null validation
3. Passenger ID uniqueness validation
4. Allowed categorical values validation
5. Numeric range validation

## Run with Astro CLI

```bash
astro dev init
cp dags/data_quality_dag.py <astro_project>/dags/data_quality_dag.py
echo "pandas>=2.0.0" >> <astro_project>/requirements.txt
cd <astro_project>
astro dev start
astro dev run dags trigger data_quality_checks_titanic
```

## Run with Local Airflow

```bash
pip install apache-airflow pandas
cp dags/data_quality_dag.py $AIRFLOW_HOME/dags/data_quality_dag.py
airflow dags trigger data_quality_checks_titanic
```

## Expected Behavior

The DAG has two validation paths:

- `pass_*` tasks validate the original public dataset and should pass.
- `fail_*` tasks validate an intentionally corrupted dataset and should fail with clear log messages.

This design demonstrates both successful data quality validation and appropriate failure handling.
