"""
Standalone encoding script — run as a subprocess, never imported into a forked process.

On macOS, PyTorch triggers SIGABRT when loaded in a forked process (Airflow's default
task execution model). Running this as a fresh subprocess avoids that entirely.

Usage: python encode_worker.py <cleaned_parquet_path> <output_npy_path>
"""
import os
import sys

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["MKL_NUM_THREADS"] = "1"
os.environ["TOKENIZERS_PARALLELISM"] = "false"

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline.similarity import build_canonical_text

def main():
    cleaned_path = sys.argv[1]
    output_path  = sys.argv[2]

    df = pd.read_parquet(cleaned_path)
    df["index"] = df.index

    print(f"  Encoding {len(df):,} products...", flush=True)
    texts = df.apply(build_canonical_text, axis=1).tolist()

    from sentence_transformers import SentenceTransformer
    model = SentenceTransformer("all-MiniLM-L6-v2")
    embeddings = model.encode(
        texts,
        show_progress_bar=True,
        convert_to_numpy=True,
        batch_size=32,
    )

    np.save(output_path, embeddings)
    print(f"  Done — {len(embeddings):,} vectors saved to {output_path}", flush=True)


if __name__ == "__main__":
    main()
