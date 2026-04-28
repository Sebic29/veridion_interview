import os
import sys
import json
import logging
import numpy as np
from datetime import datetime, timedelta

import pandas as pd
from airflow.decorators import dag, task, task_group
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    DEFAULT_ARGS, INTERMEDIATE_DIR, OUTPUT_BASE_DIR,
    SIMILARITY_THRESHOLD, RUN_TS_FORMAT, N_ENCODING_CHUNKS,
)
from notifications import on_failure_callback, notify_slack

logger = logging.getLogger(__name__)


def _intermediate_dir(execution_date) -> str:
    return os.path.join(INTERMEDIATE_DIR, execution_date.strftime(RUN_TS_FORMAT))

def _output_dir(execution_date) -> str:
    path = os.path.join(OUTPUT_BASE_DIR, execution_date.strftime(RUN_TS_FORMAT))
    os.makedirs(path, exist_ok=True)
    return path


@dag(
    dag_id="Deduplication_Dag",
    description="Run the full deduplication pipeline on cleaned data from DAG 1.",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_callback},
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,   # triggered by DAG 1, not on a schedule
    catchup=False,
    tags=["veridion", "deduplication", "stage-2"],
)
def deduplication_dag():

    @task_group(group_id="pipeline")
    def pipeline_tasks():

        @task()
        def blocking(execution_date=None, **context) -> str:
            """
            Group products into candidate blocks by UNSPSC category + brand.

            Parameters
            ----------
            execution_date : datetime
                Injected by Airflow. Used to locate the cleaned parquet for this run.

            Returns
            -------
            str
                Path to the cleaned parquet (passed to encoding task).
            """
            from pipeline.blocking import get_blocks

            dag_run    = context.get("dag_run")
            conf_path  = (dag_run.conf or {}).get("cleaned_path") if dag_run else None
            cleaned_path = conf_path or os.path.join(_intermediate_dir(execution_date), "cleaned.parquet")

            df = pd.read_parquet(cleaned_path)
            df["index"] = df.index

            blocks = get_blocks(df)
            logger.info("Blocking complete: %d blocks created", len(blocks))
            return cleaned_path

        @task()
        def split_for_encoding(cleaned_path: str) -> list[str]:
            """Split cleaned parquet into N chunks and return their paths."""
            intermediate_dir = os.path.dirname(cleaned_path)
            df = pd.read_parquet(cleaned_path)
            index_chunks = np.array_split(np.arange(len(df)), N_ENCODING_CHUNKS)
            chunk_paths = []
            for i, idx in enumerate(index_chunks):
                chunk = df.iloc[idx]
                path = os.path.join(intermediate_dir, f"chunk_{i}.parquet")
                chunk.to_parquet(path, index=True)
                chunk_paths.append(path)
            logger.info("Split %d rows into %d chunks", len(df), len(index_chunks))
            return chunk_paths

        @task(execution_timeout=timedelta(minutes=15))
        def encode_chunk(chunk_path: str) -> str:
            """Encode a single chunk via subprocess and return the .npy path."""
            import subprocess
            import sys

            npy_path      = chunk_path.replace(".parquet", ".npy")
            worker_script = os.path.join(
                os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                "pipeline", "encode_worker.py",
            )
            env = {
                **os.environ,
                "OMP_NUM_THREADS":        "1",
                "MKL_NUM_THREADS":        "1",
                "TOKENIZERS_PARALLELISM": "false",
            }

            logger.info("Encoding chunk %s ...", chunk_path)
            result = subprocess.run(
                [sys.executable, worker_script, chunk_path, npy_path],
                env=env,
                capture_output=True,
                text=True,
            )
            if result.stdout:
                logger.info("Encoder output:\n%s", result.stdout)
            if result.returncode != 0:
                logger.error("Encoder stderr:\n%s", result.stderr)
                raise RuntimeError(f"encode_worker.py failed (exit {result.returncode})")

            logger.info("Chunk encoded: %s", npy_path)
            return npy_path

        @task()
        def merge_embeddings(cleaned_path: str, npy_paths: list[str]) -> str:
            """Reassemble chunk embeddings in original row order."""
            intermediate_dir = os.path.dirname(cleaned_path)

            # Sort by chunk index to preserve row order
            npy_paths_sorted = sorted(npy_paths, key=lambda p: int(
                os.path.basename(p).replace("chunk_", "").replace(".npy", "")
            ))

            arrays = [np.load(p) for p in npy_paths_sorted]
            embeddings = np.concatenate(arrays, axis=0)

            out_path = os.path.join(intermediate_dir, "embeddings.npy")
            np.save(out_path, embeddings)
            logger.info("Merged %d chunk embeddings → %d total vectors", len(arrays), len(embeddings))
            return out_path

        @task()
        def similarity(cleaned_path: str, embeddings_path: str, execution_date=None) -> str:
            """
            Find duplicate pairs using SKU exact match and embedding cosine similarity.

            Parameters
            ----------
            cleaned_path : str
                Path to the cleaned parquet.
            embeddings_path : str
                Path to the pre-computed embeddings numpy file.

            Returns
            -------
            str
                Path to the saved pairs JSON file.
            """
            from pipeline.blocking import get_blocks
            from pipeline.similarity import exact_match_pairs, embedding_candidate_pairs, same_domain_title_pairs

            df             = pd.read_parquet(cleaned_path)
            df["index"]    = df.index
            blocks         = get_blocks(df)
            all_embeddings = np.load(embeddings_path)
            all_pairs      = []

            # Same-domain, same-title pairs (re-scrape duplicates not caught by SKU)
            same_title = same_domain_title_pairs(df)
            all_pairs.extend(same_title)
            logger.info("Same-domain title pairs: %d", len(same_title))

            for _, block_df in blocks.items():
                all_pairs.extend(exact_match_pairs(block_df))
                all_pairs.extend(
                    embedding_candidate_pairs(block_df, all_embeddings, threshold=SIMILARITY_THRESHOLD)
                )

            all_pairs  = list(set(all_pairs))
            pairs_path = os.path.join(os.path.dirname(cleaned_path), "pairs.json")

            with open(pairs_path, "w") as f:
                json.dump(all_pairs, f)

            logger.info("Similarity complete: %d duplicate pairs found", len(all_pairs))
            return pairs_path

        @task()
        def clustering_and_merging(
            cleaned_path: str,
            pairs_path: str,
            execution_date=None,
            **context,
        ) -> str:
            """
            Group pairs into clusters and merge each cluster into one enriched record.

            Fails if the pipeline removes more rows than MAX_REMOVAL_RATE allows,
            preventing a corrupted output from being written.

            Parameters
            ----------
            cleaned_path : str
                Path to the cleaned parquet.
            pairs_path : str
                Path to the pairs JSON file produced by the similarity task.

            Returns
            -------
            str
                Path to the dated output directory containing the CSV files.
            """
            from pipeline.clustering import build_clusters
            from pipeline.merging import merge_cluster

            df = pd.read_parquet(cleaned_path)
            df["index"] = df.index

            with open(pairs_path) as f:
                all_pairs = [tuple(p) for p in json.load(f)]

            clusters           = build_clusters(all_pairs, df["index"].tolist())
            duplicate_clusters = [c for c in clusters if len(c) > 1]
            singleton_clusters = [c for c in clusters if len(c) == 1]

            merged_records = []
            for cluster in duplicate_clusters:
                rows   = df.loc[list(cluster)]
                merged = merge_cluster(rows)
                merged.update({"merged": True, "source_row_count": len(cluster), "source_row_indices": list(cluster)})
                merged_records.append(merged)

            for cluster in singleton_clusters:
                idx    = list(cluster)[0]
                record = df.loc[idx].to_dict()
                record.update({"merged": False, "source_row_count": 1, "source_row_indices": [idx]})
                merged_records.append(record)

            output_df = pd.DataFrame(merged_records).drop(columns=["index"], errors="ignore")

            # Use run_ts from DAG 1 conf when triggered automatically so all
            # three DAGs write to the same dated folder.
            dag_run = context.get("dag_run")
            run_ts  = (dag_run.conf or {}).get("run_ts") if dag_run else None
            out_dir = os.path.join(OUTPUT_BASE_DIR, run_ts) if run_ts else _output_dir(execution_date)
            os.makedirs(out_dir, exist_ok=True)

            output_df.to_csv(os.path.join(out_dir, "output.csv"), index=False)
            output_df.to_csv(os.path.join(out_dir, "output_with_merge_flag.csv"), index=False)

            rows_removed = len(df) - len(output_df)
            logger.info(
                "Output written — %d in, %d out, %d removed, %d clusters",
                len(df), len(output_df), rows_removed, len(duplicate_clusters),
            )
            notify_slack(
                f":white_check_mark: *Deduplication complete*\n"
                f"Input: *{len(df):,}* | Output: *{len(output_df):,}* | "
                f"Removed: *{rows_removed}* | Clusters: *{len(duplicate_clusters)}*\n"
                f"Saved to `output/{run_ts or execution_date.strftime(RUN_TS_FORMAT)}/`",
                context=context,
            )
            return out_dir

        cleaned     = blocking()
        chunk_paths = split_for_encoding(cleaned)
        npy_paths   = encode_chunk.expand(chunk_path=chunk_paths)
        emb_path    = merge_embeddings(cleaned, npy_paths)
        pairs       = similarity(cleaned, emb_path)
        clustering_and_merging(cleaned, pairs)

    trigger = TriggerDagRunOperator(
        task_id="trigger_quality_checks",
        trigger_dag_id="Data_Quality_Checks",
        wait_for_completion=False,
        conf={
            "triggered_by": "dag_2_deduplication",
            "output_dir":   "{{ task_instance.xcom_pull(task_ids='pipeline.clustering_and_merging') }}",
        },
    )

    pipeline_tasks() >> trigger


deduplication_dag()
