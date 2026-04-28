import os
import sys
import json
import logging
from datetime import datetime

import pandas as pd
from airflow.decorators import dag, task

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    DEFAULT_ARGS, INTERMEDIATE_DIR, OUTPUT_BASE_DIR,
    INPUT_PATH, QUALITY_REPORT_NAME, SNAPSHOT_NAME, RUN_TS_FORMAT,
)
from notifications import on_failure_callback, notify_slack

logger = logging.getLogger(__name__)

CRITICAL_CHECKS = {
    "Sanity",
    "Traceability",
    "Null Degradation",
    "Enrichment",
}




@dag(
    dag_id="Data_Quality_Checks",
    description="Run DQ checks on pipeline output and compare before vs after cleaning.",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_callback},
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,   # triggered by DAG 2, not on a schedule
    catchup=False,
    tags=["veridion", "quality", "stage-3"],
)
def quality_dag():

    @task()
    def run_quality_checks(execution_date=None, **context) -> dict:
        """
        Run 6 automated DQ checks on the pipeline output.

        Reads the output CSVs from data/output/{date}/ and the original
        parquet, runs every check in quality/checks.py, and saves the full
        results to data/output/{date}/quality_report.json.

        Parameters
        ----------
        execution_date : datetime
            Injected by Airflow. Used to locate the correct dated output files.

        Returns
        -------
        dict
            Quality report: list of check results keyed by check name.
        """
        from pipeline.cleaning import clean
        from quality.checks import (
            check_sanity, check_traceability, check_null_degradation,
            check_enrichment,
        )

        dag_run    = context.get("dag_run")
        conf_dir   = (dag_run.conf or {}).get("output_dir") if dag_run else None
        date_str   = execution_date.strftime(RUN_TS_FORMAT)
        output_dir = conf_dir or os.path.join(OUTPUT_BASE_DIR, date_str)

        original = pd.read_parquet(INPUT_PATH)
        output   = pd.read_csv(os.path.join(output_dir, "output.csv"))
        merged   = pd.read_csv(os.path.join(output_dir, "output_with_merge_flag.csv"))
        merged   = merged[merged["merged"] == True]
        cleaned  = clean(original.copy())

        results = [
            check_sanity(original, output),
            check_traceability(output, original),
            check_null_degradation(cleaned, output),
            check_enrichment(merged, original),
        ]

        report_path = os.path.join(output_dir, QUALITY_REPORT_NAME)
        with open(report_path, "w") as f:
            json.dump(results, f, indent=2, default=str)

        logger.info("Quality report saved to %s", report_path)

        # Return as dict keyed by check name for easy lookup downstream
        return {r["check"]: r for r in results}

    @task()
    def compare_before_after(quality_results: dict, execution_date=None, **context) -> dict:
        """
        Compare key metrics before cleaning (snapshot from DAG 1) vs pipeline output.

        Loads the pre_pipeline_snapshot.json written by DAG 1 and computes
        a side-by-side comparison of null rates, row counts, and deduplication stats.

        Parameters
        ----------
        quality_results : dict
            Check results produced by run_quality_checks.

        Returns
        -------
        dict
            Comparison report with before/after values for each tracked metric.
        """
        dag_run       = context.get("dag_run")
        conf_dir      = (dag_run.conf or {}).get("output_dir") if dag_run else None
        date_str      = execution_date.strftime(RUN_TS_FORMAT)
        output_dir    = conf_dir or os.path.join(OUTPUT_BASE_DIR, date_str)
        # Snapshot lives in intermediate, keyed by the same run_ts DAG 1 used.
        run_ts        = os.path.basename(output_dir)
        snapshot_path = os.path.join(INTERMEDIATE_DIR, run_ts, SNAPSHOT_NAME)

        with open(snapshot_path) as f:
            before = json.load(f)

        output = pd.read_csv(os.path.join(output_dir, "output.csv"))
        merged_out = output[output["merged"] == True] if "merged" in output.columns else pd.DataFrame()

        key_columns = ["brand", "product_name", "product_title", "description"]
        after_nulls = {
            col: round(output[col].isna().mean() * 100, 2)
            for col in key_columns if col in output.columns
        }

        rows_removed       = before["total_rows"] - len(output)
        clusters_found     = len(merged_out)
        total_dupl_pct     = round(rows_removed / before["total_rows"] * 100, 2)

        comparison = {
            "run_date":        run_ts,
            "completed_at":    execution_date.strftime(RUN_TS_FORMAT),
            "rows": {
                "before_cleaning": before["total_rows"],
                "after_pipeline":  len(output),
                "removed":         rows_removed,
                "removal_pct":     round(rows_removed / before["total_rows"] * 100, 2),
            },
            "null_rates_pct": {
                col: {
                    "before_cleaning": before["null_rates_pct"].get(col),
                    "after_pipeline":  after_nulls.get(col),
                    "change":          round(
                        (after_nulls.get(col, 0) or 0) - (before["null_rates_pct"].get(col) or 0), 2
                    ),
                }
                for col in key_columns
            },
            "deduplication": {
                "clusters_found":       clusters_found,
                "rows_removed":         rows_removed,
                "total_duplicates_pct": total_dupl_pct,
            },
        }

        comparison_path = os.path.join(output_dir, "before_after_report.json")
        with open(comparison_path, "w") as f:
            json.dump(comparison, f, indent=2)

        logger.info("Before/after comparison saved to %s", comparison_path)
        logger.info(
            "Rows: %d → %d (-%d removed | %.2f%%)",
            comparison["rows"]["before_cleaning"],
            comparison["rows"]["after_pipeline"],
            comparison["rows"]["removed"],
            comparison["rows"]["removal_pct"],
        )
        for col, vals in comparison["null_rates_pct"].items():
            logger.info(
                "Null rate [%s]: %.1f%% → %.1f%% (change: %+.1f%%)",
                col, vals["before_cleaning"] or 0, vals["after_pipeline"] or 0, vals["change"],
            )

        return comparison

    @task()
    def evaluate_quality_gate(quality_results: dict, comparison: dict, **context) -> None:
        """
        Final gate — fails the DAG if any critical quality check did not pass.

        Critical checks are defined in CRITICAL_CHECKS. Informational checks
        (Coverage, Cross-Domain Ratio) are excluded from the gate — they report
        metrics but do not indicate a pipeline defect.

        Parameters
        ----------
        quality_results : dict
            Check results produced by run_quality_checks.
        comparison : dict
            Before/after report produced by compare_before_after.
        """
        failed = [
            name for name, result in quality_results.items()
            if name in CRITICAL_CHECKS and not result.get("passed", True)
        ]

        passed_count = sum(1 for n, r in quality_results.items() if r.get("passed", True))
        total_count  = len(quality_results)

        if failed:
            msg = (
                f":x: *Quality gate failed* — {len(failed)} critical check(s) did not pass:\n"
                + "\n".join(f"  • `{name}`" for name in failed)
                + f"\n\nBefore/after: "
                f"{comparison['rows']['before_cleaning']:,} rows → "
                f"{comparison['rows']['after_pipeline']:,} rows "
                f"({comparison['rows']['removal_pct']}% removed)"
            )
            notify_slack(msg, context=context)
            raise ValueError(
                f"Quality gate failed. Critical checks that did not pass: {failed}"
            )

        msg = (
            f":large_green_circle: *Quality gate passed* — {passed_count}/{total_count} checks passed\n"
            f"Rows: *{comparison['rows']['before_cleaning']:,}* → *{comparison['rows']['after_pipeline']:,}* "
            f"({comparison['rows']['removed']} removed | {comparison['rows']['removal_pct']}%)\n"
            f"Brand nulls: *{comparison['null_rates_pct']['brand']['before_cleaning']}%* → "
            f"*{comparison['null_rates_pct']['brand']['after_pipeline']}%*\n"
            f"Duplicate clusters found: *{comparison['deduplication']['clusters_found']}*"
        )
        notify_slack(msg, context=context)
        logger.info("Quality gate passed. %d/%d checks passed.", passed_count, total_count)

        # Write a timestamp file so the Streamlit dashboard knows a new run is ready.
        signal_path = os.path.join(OUTPUT_BASE_DIR, "last_run.json")
        with open(signal_path, "w") as f:
            json.dump({
                "last_run_date":   comparison["run_date"],
                "completed_at":    datetime.utcnow().isoformat(),
                "rows_in":         comparison["rows"]["before_cleaning"],
                "rows_out":        comparison["rows"]["after_pipeline"],
                "clusters_found":  comparison["deduplication"]["clusters_found"],
                "checks_passed":   f"{passed_count}/{total_count}",
            }, f, indent=2)

    results    = run_quality_checks()
    comparison = compare_before_after(results)
    evaluate_quality_gate(results, comparison)


quality_dag()
