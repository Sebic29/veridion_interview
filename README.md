# Veridion Product Deduplication Pipeline

A production-grade deduplication pipeline for a real-world scraped product catalog of **21,946 rows** collected from multiple e-commerce websites. The pipeline identifies duplicate products across sites, merges them into single enriched records, and runs 4 automated data quality checks after every run.

**Result:** 21,946 → 19,001 rows · 2,945 duplicates removed · 13.42% deduplication rate · 4/4 quality checks pass · 0 known false positives

---

## How it works

The pipeline starts automatically when Docker comes up — the three DAGs run end-to-end without any manual trigger: `Cleaning_Dag` → `Deduplication_Dag` → `Data_Quality_Checks`.

**Where to find things once Docker is running:**

| What | Location |
|------|----------|
| Airflow UI | `http://localhost:8081` — trigger and monitor each DAG (login: `admin / admin`) |
| Live dashboard | `http://localhost:8501` — KPIs, quality checks, deduplication progress |
| Pipeline docs | `http://localhost:8088` — full technical documentation |

> **Airflow credentials:** username `admin` · password `admin`  

The HTML documentation is also available offline: open `docs/PIPELINE.html` directly in any browser — no server needed.

**The dashboard updates automatically.** When DAG 3 finishes it writes a signal file that the dashboard polls every 10 seconds. New results appear within 10 seconds of the pipeline completing — no manual refresh needed.

---

## What's inside

```
dags/
  config.py               — shared config (paths, thresholds, Airflow defaults)
  dag_1_cleaning.py       — DAG 1: cleaning + snapshot + gate + trigger
  dag_2_deduplication.py  — DAG 2: blocking + encoding + similarity + merge
  dag_3_quality.py        — DAG 3: quality checks + before/after report + gate

pipeline/
  cleaning.py             — brand recovery, fill product_name from title
  blocking.py             — 3-pass blocking (UNSPSC+brand, industry+brand, title-prefix+brand)
  encode_worker.py        — subprocess encoder (avoids macOS fork-safety SIGABRT)
  similarity.py           — SKU exact match, same-domain title pairs, embedding similarity
  clustering.py           — connected components (networkx)
  merging.py              — longest-string + union-array merge strategy

quality/
  checks.py               — Sanity, Traceability, Null Degradation, Enrichment

dashboard.py              — Streamlit quality dashboard
main.py                   — standalone runner (no Airflow, for quick local testing)
main_test.py              — interactive REPL to query output datasets
docs/PIPELINE.html        — full technical documentation (open in browser)
data/
  veridion_product_deduplication_challenge.snappy.parquet   — input data
```

---

## Running with Docker (recommended)

The easiest way to run everything — no manual Python setup, no Airflow config. One command starts all services.

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- At least **8 GB of free disk space** (the image includes PyTorch and Airflow)

### Start all services

```bash
docker compose up --build
```

The first build takes **10–15 minutes** (downloading and installing PyTorch, Airflow, and all dependencies). Subsequent starts are instant.

### What starts

| Service | URL | Description |
|---------|-----|-------------|
| Airflow UI | `http://localhost:8081` | Trigger and monitor pipeline runs. Login: `admin / admin` |
| Streamlit dashboard | `http://localhost:8501` | Live quality dashboard — auto-updates after every run |
| Pipeline docs | `http://localhost:8088` | PIPELINE.html — full technical documentation |

### Run the pipeline

The pipeline starts automatically once the containers are up — no manual trigger needed.

`Cleaning_Dag` → `Deduplication_Dag` → `Data_Quality_Checks` run in sequence on their own.

- Open `http://localhost:8081` to monitor progress (login: `admin / admin`)
- Open `http://localhost:8501` — the dashboard updates within 10 seconds of the pipeline finishing

> **Note:** When running via Docker, Airflow is on port **8081** (not 8080) to avoid conflicts with other services.

### Stop all services

```bash
docker compose down
```

Output files in `data/output/` are preserved on your local machine — they are mounted as a volume, not stored inside the container.

---

## Viewing the results

### Streamlit dashboard

Shows KPIs, quality check results, deduplication progress, and cluster statistics for any pipeline run.

When running with Docker, the dashboard is available at `http://localhost:8501` automatically.

**The dashboard updates automatically after every pipeline run.** Here is how it works:

1. DAG 3 (`Data_Quality_Checks`) writes `data/output/last_run.json` after every successful run
2. The dashboard polls that file every 10 seconds using `streamlit-autorefresh`
3. When a new run is detected, the run selector updates and the latest results are loaded automatically

You do not need to restart or refresh the dashboard manually — leave it open in a browser tab and it will reflect the latest pipeline output within 10 seconds of DAG 3 completing.

The run selector in the sidebar lets you switch between any historical run at any time.

### Technical documentation

Open `docs/PIPELINE.html` in any browser — no server needed. When Docker is running it is also served at `http://localhost:8088`.

The HTML has 4 tabs:
- **Technical Reference** — full pipeline architecture, each phase with examples
- **Improvements & Decisions** — every major design decision, what the problem was, what was tried, what was chosen
- **Airflow Orchestration** — DAG structure, task flow, shared config
- **Data Quality Checks** — each of the 4 checks explained with concrete examples

---

## Configuration

All tunable parameters are in `dags/config.py`:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `SIMILARITY_THRESHOLD` | `0.87` | Cosine similarity threshold for embedding matching |
| `BRAND_NULL_RATE_MAX` | `0.55` | DAG 1 fails if brand null rate after cleaning exceeds this |
| `N_ENCODING_CHUNKS` | `8` | Number of parallel encoding partitions (tune to available CPU cores) |
| `SLACK_WEBHOOK_URL` | `""` | Optional — leave empty to disable Slack alerts |

---

## How the pipeline works (short version)

```
Input parquet (21,946 rows)
  │
  ▼ DAG 1 — Cleaning
  │  • Fill missing product_name from product_title
  │  • Recover brand from title/description/summary (3-pass regex)
  │  • Brand null rate: 67.8% → 49.1%
  │
  ▼ DAG 2 — Deduplication
  │  • Method 0: same-domain title pairs (exact match, global pass)
  │  • 3-pass blocking: UNSPSC+brand, industry+brand, title-prefix+brand
  │  • Split data into 8 chunks, encode in parallel → 384-dim vectors (all-MiniLM-L6-v2)
  │  • SKU exact match + cosine similarity ≥ 0.87 (cross-domain only)
  │  • Connected-component clustering → 1,393 clusters
  │  • Merge each cluster: longest string wins, array fields unioned
  │
  ▼ DAG 3 — Quality Checks
  │  • Sanity: output ≤ input, removal rate < 50%
  │  • Traceability: every source index valid, no row lost or double-counted
  │  • Null Degradation: no key column has more nulls than before
  │  • Enrichment: every merged cluster has fewer nulls than its sources
  │
  ▼ Output (19,001 rows)
     • 2,945 rows removed (13.42% deduplication rate)
     • 1,393 clusters (1,367 same-domain + 26 cross-domain)
     • 0 known false positives
     • 4/4 quality checks pass
```

---

## Slack notifications (optional)

The pipeline sends Slack alerts on task failure and a summary message after every successful run. To enable:

1. Create a Slack incoming webhook at `api.slack.com/apps`
2. Set in `dags/config.py`:
```python
SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/XXX/YYY/ZZZ"
SLACK_CHANNEL     = "#your-channel"
```

If left empty the pipeline runs normally — Slack is silently skipped.
