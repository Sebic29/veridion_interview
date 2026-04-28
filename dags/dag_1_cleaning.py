import os
import sys
import json
import logging
from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import DEFAULT_ARGS, INPUT_PATH, INTERMEDIATE_DIR, BRAND_NULL_RATE_MAX, RUN_TS_FORMAT
from notifications import on_failure_callback, notify_slack

logger = logging.getLogger(__name__)


@dag(
    dag_id="Cleaning_Dag",
    description="Clean raw product data, validate brand coverage, trigger deduplication.",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_callback},
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["veridion", "cleaning", "stage-1"],
)
def cleaning_dag():

    @task()
    def clean_data(execution_date=None, **context) -> str:
        """
        Load the raw parquet, run all cleaning steps, and save the result.

        Output is written to intermediate/{date}/cleaned.parquet — partitioned
        by run date so previous runs are never overwritten.

        Returns
        -------
        str
            Path to the saved cleaned parquet file.
        """
        from pipeline.cleaning import clean

        date_str    = execution_date.strftime(RUN_TS_FORMAT)
        output_dir  = os.path.join(INTERMEDIATE_DIR, date_str)
        os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, "cleaned.parquet")

        logger.info("Loading raw data from %s", INPUT_PATH)
        df = pd.read_parquet(INPUT_PATH)
        df = clean(df)
        df.to_parquet(output_path, index=True)

        logger.info("Cleaned data saved to %s (%d rows)", output_path, len(df))
        notify_slack(
            f":broom: *Cleaning complete* — {len(df):,} rows | saved to `{date_str}/cleaned.parquet`",
            context=context,
        )
        return output_path

    @task()
    def snapshot_metrics(cleaned_path: str, **context) -> dict:
        """
        Measure null rates and row count on the cleaned data and save a snapshot.

        The snapshot is saved to intermediate/{date}/pre_pipeline_snapshot.json
        and used by DAG 3 to produce a before-vs-after comparison report.

        Parameters
        ----------
        cleaned_path : str
            Path to the cleaned parquet file produced by clean_data.

        Returns
        -------
        dict
            Snapshot metrics: total_rows, null_rates_pct, unique_domains.
        """
        df       = pd.read_parquet(cleaned_path)
        date_str = os.path.basename(os.path.dirname(cleaned_path))

        key_columns = ["brand", "product_name", "product_title", "description"]
        null_rates  = {
            col: round(df[col].isna().mean() * 100, 2)
            for col in key_columns if col in df.columns
        }

        snapshot = {
            "run_date":       date_str,
            "total_rows":     len(df),
            "unique_domains": int(df["root_domain"].nunique()) if "root_domain" in df.columns else None,
            "null_rates_pct": null_rates,
        }

        snapshot_path = os.path.join(INTERMEDIATE_DIR, date_str, "pre_pipeline_snapshot.json")
        with open(snapshot_path, "w") as f:
            json.dump(snapshot, f, indent=2)

        logger.info("Snapshot saved: %s", snapshot)
        return snapshot

    @task.short_circuit()
    def validate_brand_coverage(snapshot: dict, **context) -> bool:
        """
        Gate task — short-circuits the DAG if brand null rate is too high.

        If brand nulls after cleaning still exceed BRAND_NULL_RATE_MAX, DAG 2
        should not run — blocking will be too imprecise to produce reliable results.

        Parameters
        ----------
        snapshot : dict
            Metrics snapshot produced by snapshot_metrics.

        Returns
        -------
        bool
            True  → brand coverage is acceptable, DAG continues.
            False → brand null rate too high, remaining tasks are skipped.
        """
        brand_null = snapshot["null_rates_pct"].get("brand", 100.0)
        threshold  = BRAND_NULL_RATE_MAX * 100

        if brand_null > threshold:
            logger.warning(
                "Brand null rate %.1f%% exceeds threshold %.1f%% — skipping pipeline.",
                brand_null, threshold,
            )
            notify_slack(
                f":warning: *Cleaning validation failed*\n"
                f"Brand null rate: *{brand_null}%* (max allowed: {threshold}%)\n"
                f"DAG 2 will not be triggered.",
                context=context,
            )
            return False

        logger.info("Brand null rate %.1f%% is within threshold. Proceeding.", brand_null)
        return True

    cleaned_path = clean_data()
    snapshot     = snapshot_metrics(cleaned_path)
    gate         = validate_brand_coverage(snapshot)

    trigger = TriggerDagRunOperator(
        task_id="trigger_deduplication",
        trigger_dag_id="Deduplication_Dag",
        wait_for_completion=False,
        conf={
            "triggered_by": "dag_1_cleaning",
            "cleaned_path": "{{ task_instance.xcom_pull(task_ids='clean_data') }}",
            "run_ts":       "{{ execution_date.strftime('%Y-%m-%d_%H-%M') }}",
        },
    )

    gate >> trigger


cleaning_dag()
