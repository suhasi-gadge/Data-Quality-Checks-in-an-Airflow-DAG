"""
Airflow DAG: Data Quality Checks for a Public Titanic Dataset

Purpose:
    Simulates data ingestion from a public CSV source and applies automated
    data quality checks before downstream analytics consumption.

Dataset:
    Titanic passenger dataset from Data Science Dojo public GitHub repository.
    Raw URL:
    https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv

How this DAG demonstrates success and failure:
    1. ingest_titanic_dataset downloads the public dataset.
    2. prepare_pass_dataset keeps the source dataset unchanged for a pass scenario.
    3. prepare_fail_dataset intentionally injects duplicate IDs, null key values,
       invalid categorical values, and invalid numeric ranges.
    4. The same validation checks are applied to both datasets.
       - pass_* tasks should pass.
       - fail_* tasks are expected to fail and log the reason clearly.

Airflow compatibility:
    Designed for Airflow 2.x using PythonOperator.
"""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Iterable

import pandas as pd
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator


DATA_URL = "https://raw.githubusercontent.com/datasciencedojo/datasets/master/titanic.csv"
DATA_DIR = Path("/tmp/airflow_data_quality_titanic")
RAW_FILE = DATA_DIR / "titanic_raw.csv"
PASS_FILE = DATA_DIR / "titanic_pass.csv"
FAIL_FILE = DATA_DIR / "titanic_fail.csv"

REQUIRED_COLUMNS = [
    "PassengerId",
    "Survived",
    "Pclass",
    "Name",
    "Sex",
    "Age",
    "SibSp",
    "Parch",
    "Ticket",
    "Fare",
    "Cabin",
    "Embarked",
]


def _load_csv(path: str | Path) -> pd.DataFrame:
    """Load a CSV file and raise an Airflow-friendly failure if unavailable."""
    path = Path(path)
    if not path.exists():
        raise AirflowFailException(f"Input file not found: {path}")
    return pd.read_csv(path)


def _fail_if_errors(check_name: str, errors: Iterable[str]) -> None:
    """Centralized pass/fail logger for all validation tasks."""
    errors = list(errors)
    if errors:
        message = f"[FAILED] {check_name}: " + " | ".join(errors)
        logging.error(message)
        raise AirflowFailException(message)

    logging.info("[PASSED] %s", check_name)


def ingest_titanic_dataset() -> str:
    """
    Simulate data ingestion by downloading a public CSV dataset.

    Returns:
        Local path to the raw ingested file.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    logging.info("Downloading Titanic dataset from: %s", DATA_URL)
    df = pd.read_csv(DATA_URL)
    df.to_csv(RAW_FILE, index=False)

    logging.info(
        "Ingested dataset successfully: rows=%s, columns=%s, output=%s",
        len(df),
        len(df.columns),
        RAW_FILE,
    )
    return str(RAW_FILE)


def prepare_pass_dataset() -> str:
    """
    Prepare a dataset expected to pass the configured checks.

    Note:
        The public Titanic dataset has missing values in non-critical fields
        such as Age and Cabin. The checks below intentionally allow nullable
        Age/Cabin values while enforcing critical analytical fields.
    """
    df = _load_csv(RAW_FILE)
    df.to_csv(PASS_FILE, index=False)
    logging.info("Prepared pass dataset at %s with %s rows.", PASS_FILE, len(df))
    return str(PASS_FILE)


def prepare_fail_dataset() -> str:
    """
    Prepare a dataset expected to fail by injecting common data quality issues:
        - duplicate primary key
        - missing key values
        - invalid categorical values
        - invalid numeric ranges
    """
    df = _load_csv(RAW_FILE)

    # Duplicate one passenger record to violate primary-key uniqueness.
    duplicate_row = df.iloc[[0]].copy()
    df = pd.concat([df, duplicate_row], ignore_index=True)

    # Inject critical nulls.
    df.loc[1, "PassengerId"] = pd.NA
    df.loc[2, "Name"] = pd.NA

    # Inject invalid categorical values.
    df.loc[3, "Survived"] = 3
    df.loc[4, "Pclass"] = 9
    df.loc[5, "Sex"] = "unknown"
    df.loc[6, "Embarked"] = "X"

    # Inject invalid numeric values.
    df.loc[7, "Age"] = -5
    df.loc[8, "Fare"] = -10

    df.to_csv(FAIL_FILE, index=False)
    logging.info("Prepared intentionally failing dataset at %s with %s rows.", FAIL_FILE, len(df))
    return str(FAIL_FILE)


def check_schema_and_row_count(dataset_path: str) -> None:
    """Check that the dataset is non-empty and contains the expected columns."""
    df = _load_csv(dataset_path)

    errors = []
    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(df.columns))
    if missing_columns:
        errors.append(f"missing required columns={missing_columns}")

    if df.empty:
        errors.append("dataset has zero rows")

    _fail_if_errors("schema_and_row_count_check", errors)


def check_critical_non_nulls(dataset_path: str) -> None:
    """Check non-null constraints for critical business columns."""
    df = _load_csv(dataset_path)
    critical_columns = ["PassengerId", "Survived", "Pclass", "Name", "Sex"]

    errors = []
    for column in critical_columns:
        null_count = int(df[column].isna().sum())
        if null_count > 0:
            errors.append(f"{column} has {null_count} null value(s)")

    _fail_if_errors("critical_non_null_check", errors)


def check_passenger_id_uniqueness(dataset_path: str) -> None:
    """Check that PassengerId behaves like a unique primary key."""
    df = _load_csv(dataset_path)

    duplicate_count = int(df["PassengerId"].duplicated(keep=False).sum())
    errors = []
    if duplicate_count > 0:
        sample_ids = df.loc[df["PassengerId"].duplicated(keep=False), "PassengerId"].dropna().unique()[:5]
        errors.append(
            f"PassengerId has {duplicate_count} duplicate row occurrence(s); "
            f"sample duplicate IDs={list(sample_ids)}"
        )

    _fail_if_errors("passenger_id_uniqueness_check", errors)


def check_allowed_categorical_values(dataset_path: str) -> None:
    """Check allowed values for categorical fields used in analytics."""
    df = _load_csv(dataset_path)

    allowed_values = {
        "Survived": {0, 1},
        "Pclass": {1, 2, 3},
        "Sex": {"male", "female"},
        # Embarked can be null in the raw source, but non-null values must be valid.
        "Embarked": {"C", "Q", "S"},
    }

    errors = []
    for column, allowed in allowed_values.items():
        observed = set(df[column].dropna().unique())
        invalid = sorted(observed - allowed)
        if invalid:
            errors.append(f"{column} contains invalid value(s): {invalid}")

    _fail_if_errors("allowed_categorical_values_check", errors)


def check_numeric_ranges(dataset_path: str) -> None:
    """Check valid numeric ranges for fields used by downstream analytics."""
    df = _load_csv(dataset_path)

    errors = []

    invalid_age_count = int(df["Age"].dropna().lt(0).sum() + df["Age"].dropna().gt(100).sum())
    if invalid_age_count > 0:
        errors.append(f"Age has {invalid_age_count} value(s) outside range 0-100")

    invalid_fare_count = int(df["Fare"].dropna().lt(0).sum() + df["Fare"].dropna().gt(600).sum())
    if invalid_fare_count > 0:
        errors.append(f"Fare has {invalid_fare_count} value(s) outside range 0-600")

    _fail_if_errors("numeric_range_check", errors)


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 0,
}


with DAG(
    dag_id="data_quality_checks_titanic",
    description="Ingest a public Titanic dataset and run automated data quality validations.",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["data-quality", "pandas", "validation", "public-dataset"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_titanic_dataset",
        python_callable=ingest_titanic_dataset,
    )

    prepare_pass = PythonOperator(
        task_id="prepare_pass_dataset",
        python_callable=prepare_pass_dataset,
    )

    prepare_fail = PythonOperator(
        task_id="prepare_fail_dataset",
        python_callable=prepare_fail_dataset,
    )

    pass_schema = PythonOperator(
        task_id="pass_schema_and_row_count_check",
        python_callable=check_schema_and_row_count,
        op_kwargs={"dataset_path": str(PASS_FILE)},
    )

    pass_non_null = PythonOperator(
        task_id="pass_critical_non_null_check",
        python_callable=check_critical_non_nulls,
        op_kwargs={"dataset_path": str(PASS_FILE)},
    )

    pass_unique = PythonOperator(
        task_id="pass_passenger_id_uniqueness_check",
        python_callable=check_passenger_id_uniqueness,
        op_kwargs={"dataset_path": str(PASS_FILE)},
    )

    pass_categories = PythonOperator(
        task_id="pass_allowed_categorical_values_check",
        python_callable=check_allowed_categorical_values,
        op_kwargs={"dataset_path": str(PASS_FILE)},
    )

    pass_ranges = PythonOperator(
        task_id="pass_numeric_range_check",
        python_callable=check_numeric_ranges,
        op_kwargs={"dataset_path": str(PASS_FILE)},
    )

    fail_schema = PythonOperator(
        task_id="fail_schema_and_row_count_check",
        python_callable=check_schema_and_row_count,
        op_kwargs={"dataset_path": str(FAIL_FILE)},
    )

    fail_non_null = PythonOperator(
        task_id="fail_critical_non_null_check",
        python_callable=check_critical_non_nulls,
        op_kwargs={"dataset_path": str(FAIL_FILE)},
    )

    fail_unique = PythonOperator(
        task_id="fail_passenger_id_uniqueness_check",
        python_callable=check_passenger_id_uniqueness,
        op_kwargs={"dataset_path": str(FAIL_FILE)},
    )

    fail_categories = PythonOperator(
        task_id="fail_allowed_categorical_values_check",
        python_callable=check_allowed_categorical_values,
        op_kwargs={"dataset_path": str(FAIL_FILE)},
    )

    fail_ranges = PythonOperator(
        task_id="fail_numeric_range_check",
        python_callable=check_numeric_ranges,
        op_kwargs={"dataset_path": str(FAIL_FILE)},
    )

    ingest >> [prepare_pass, prepare_fail]

    prepare_pass >> [
        pass_schema,
        pass_non_null,
        pass_unique,
        pass_categories,
        pass_ranges,
    ]

    prepare_fail >> [
        fail_schema,
        fail_non_null,
        fail_unique,
        fail_categories,
        fail_ranges,
    ]
