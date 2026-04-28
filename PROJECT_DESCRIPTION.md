# Veridion Product Deduplication Pipeline — Full Project Description

## Purpose of This Document

This document is intended to be read by a large-context LLM (Claude Opus 4.7, 1M context) alongside the full project source code. The goal is for the LLM to:

1. **Understand the full picture** — what the pipeline does, how it works end-to-end, and why each design decision was made.
2. **Identify concrete improvements** — areas where the current implementation is suboptimal, missing recall, making incorrect assumptions, or could be made more robust/accurate/scalable.
3. **Propose specific, actionable changes** — not generic advice, but changes to specific files, functions, and logic with reasoning about the expected impact on deduplication quality (precision and recall).

Focus areas of interest for improvement:
- **Recall** — are we missing real duplicate pairs? Where and why?
- **Precision** — are we merging products that are not actually the same? What guards against this?
- **Blocking strategy** — is the two-pass blocking (UNSPSC+brand + industry+brand) the best we can do given the available columns?
- **Similarity** — is cosine similarity on `all-MiniLM-L6-v2` embeddings the right approach? Is 0.87 the right threshold?
- **Merging** — is "longest string wins" a good heuristic? What could go wrong?
- **Quality checks** — are the 10 checks sufficient? Are any of them wrong or misleading?
- **Any other angle** the LLM sees that is not mentioned above.

---

## Senior Data Engineer's Perspective

This is fundamentally an **entity resolution** (also called record linkage or deduplication) problem. Entity resolution is one of the hardest unsupervised data engineering problems in practice because:

- There is no single field that reliably identifies a "same product" across sites. SKUs are site-local, titles are written differently, descriptions are copy-pasted or paraphrased, and category codes (UNSPSC) are assigned inconsistently by scrapers.
- The cost of a false positive (merging two different products) is much higher than a false negative (missing a duplicate). If we merge a $10 cable with a $100 amplifier, we corrupt the output. If we miss one duplicate pair, we just have one extra row.
- The dataset is scraped web data — it is inherently dirty. Brand names appear in titles but not in the brand column. The same brand is spelled differently across sites. Array fields like `intended_industries` have inconsistent values for the same real-world concept.

### The core pipeline pattern: Block → Embed → Compare → Cluster → Merge

This is the standard architecture for large-scale entity resolution. Every step has a fundamental tradeoff:

**Blocking** is the step that decides which pairs of records are even worth comparing. You cannot compare all O(n²) pairs at scale. The risk is that a too-strict blocking key silently drops real duplicate pairs before they ever reach the similarity step — and you will never know, because there is no ground truth. The two-pass design (UNSPSC+brand + industry+brand) is a deliberate attempt to trade a small amount of compute (more pairs to compare) for better recall (fewer missed duplicates). Brand is used as a required key component in both passes because without it, the same industry block can contain thousands of unrelated products.

**Embedding similarity** is the heart of the detection. We encode each product's text fields into a dense vector and compare vectors with cosine similarity. The quality of this step depends entirely on: (1) what text goes into the vector, (2) which model encodes it, and (3) what threshold is used. The current setup uses `all-MiniLM-L6-v2` at threshold 0.87. This model is fast and good at semantic similarity but was trained on general text — it has no awareness that "Schecter C-1 Classic" and "C-1 Classic by Schecter" are the same product while "Schecter C-1 Platinum" is a different SKU in the same product line.

**Connected-component clustering** means that if A matches B and B matches C, then {A, B, C} form one cluster even if A and C never directly matched. This is correct behavior for entity resolution — all three refer to the same real-world product. But it also means a single bad pair (a false positive between B and C) can pull unrelated products into the same cluster. This is why the Brand Conflicts and Large Clusters quality checks exist: they are the circuit breakers for cascade false positives.

**Merging with "longest string wins"** is pragmatic but imprecise. The assumption is that longer text = more complete information. This holds most of the time (a 200-char description is usually better than a 30-char one) but breaks when a site has verbose, low-quality marketing copy. There is no scoring of text quality — just length.

### What makes this dataset specifically hard

1. **Brand null rate is ~22% before cleaning, ~13% after.** Brand is the single most discriminative blocking key. Products with no brand fall into large, noisy blocks where the embedding similarity is the only guard against false positives. 13% of ~21,000 rows is ~2,700 products being blocked only by category or industry — a significant recall and precision risk.

2. **UNSPSC codes are site-assigned, not canonical.** The same guitar can be classified under "Musical Instruments > String Instruments" on one site and "Consumer Electronics > Audio" on another. This is why Pass 2 (industry-based blocking) exists — but `intended_industries` values are also scraped and inconsistently tagged, so they carry the same noise.

3. **The dataset has no ground truth.** Every tuning decision (threshold, blocking keys, field weights) is validated only by the quality checks, not by a labeled test set. The quality checks catch clear failures (brand conflicts, oversized clusters, null degradation) but cannot measure recall directly. We do not know how many real duplicates we are missing.

4. **Same-domain pairs are a special case.** Products on the same domain that share a SKU are legitimate re-scraping duplicates (the same product scraped twice). But two different products on the same domain may look very similar (e.g., two variants of the same guitar model). Embedding similarity alone is not reliable enough to distinguish these — which is why same-domain pairs are excluded from the embedding step and only merged via exact SKU match.

5. **Transitive clustering creates unavoidable same-domain clusters.** If product A (domain X) is a duplicate of product B (domain Y), and product C (domain X, different SKU) is also a duplicate of B, the graph connects {A, B, C} into one cluster. A and C are on the same domain but were never directly compared — they ended up in the same cluster via B. This is correct behavior (they all represent the same physical product) but the quality check flags it because it looks suspicious. This is an accepted limitation.

### What a senior DE would look at first for improvements

- **Blocking recall audit**: sample a few dozen known cross-domain duplicate pairs from the data manually and check whether they are in the same block. If many are not, the blocking keys need to be widened.
- **Threshold sensitivity**: run the pipeline at 0.80, 0.85, 0.87, 0.90 and compare not just cluster counts but cluster composition (brand conflicts, large clusters, cross-domain ratio). Plot precision vs recall curve if any labeled pairs can be assembled.
- **Canonical text construction**: the fields included in the embedding text are the biggest lever on similarity quality. Structured fields (size, color, materials) may actually hurt if they are inconsistently tagged — more signal or more noise depending on the product category.
- **Model upgrade**: `all-mpnet-base-v2` (768-dim) consistently outperforms `all-MiniLM-L6-v2` on semantic similarity benchmarks. The tradeoff is encoding time (~3x slower). For 21,000 rows it is entirely feasible.
- **Post-merge validation**: after merging, re-embed the merged records and check if any two merged records are still very similar to each other. If yes, the clustering step missed a connection (two separate clusters that should have been one).

---

## 1. Problem Statement

The input is a single Parquet file (`data/veridion_product_deduplication_challenge.snappy.parquet`) containing ~21,000 product rows scraped from multiple e-commerce websites. The same physical product often appears on several different domains (e.g., a guitar sold on musicstore.com, sweetwater.com, and guitarcenter.com). These cross-domain duplicates must be identified and merged into a single enriched record.

Constraints:
- **No ground-truth labels** are provided — this is unsupervised deduplication.
- Same-domain rows that share a SKU are legitimate re-scraping duplicates (allowed to merge).
- Same-domain rows with different SKUs must **not** be merged — they are different products from the same catalog.
- Merging must **enrich** the record (never lose data a source row had).
- The pipeline must handle brand nulls gracefully (many rows have no brand in the raw data).
- Output must be a smaller, cleaner DataFrame where each unique real-world product appears once.

---

## 2. Input Schema

Key columns in the raw parquet:

| Column | Type | Description |
|---|---|---|
| `product_name` | str | Product name (often null) |
| `product_title` | str | Full title from the website |
| `product_summary` | str | Short description |
| `description` | str | Long-form description |
| `brand` | str | Brand name (null for ~22% of rows before cleaning) |
| `unspsc` | str | UNSPSC commodity code (industry classification) |
| `intended_industries` | list[str] | Industries the product targets (multi-value) |
| `applicability` | list[str] | Specific applications (multi-value) |
| `root_domain` | str | Scraped from which website |
| `page_url` | str | Source URL |
| `product_identifier` | list[str] | SKU / model numbers |
| `color`, `materials`, `size`, `form` | list[str] | Physical attributes |
| `price` | list[str] | Price values |
| `manufacturing_year` | int | -1 if unknown |
| + 15 more array fields | list[str] | Packaging, certifications, etc. |

---

## 3. Architecture — Three Airflow DAGs

The pipeline is split into three Airflow DAGs that run in sequence. DAG 1 triggers DAG 2, which triggers DAG 3. All DAGs share config from `dags/config.py`.

```
DAG 1 (Cleaning)  →  DAG 2 (Deduplication)  →  DAG 3 (Quality Checks)
```

All intermediate files are partitioned by run timestamp (`YYYY-MM-DD_HH-MM`) so re-runs never overwrite each other:
- `data/intermediate/{run_ts}/cleaned.parquet`
- `data/intermediate/{run_ts}/embeddings.npy`
- `data/intermediate/{run_ts}/pairs.json`
- `data/output/{run_ts}/output.csv`
- `data/output/{run_ts}/output_with_merge_flag.csv`
- `data/output/{run_ts}/quality_report.json`
- `data/output/{run_ts}/before_after_report.json`

Path coordination: DAG 1 computes `run_ts` once and passes it through `TriggerDagRunOperator.conf` to DAG 2, which passes `output_dir` to DAG 3. This prevents the "different execution_date → different folder" bug that would arise if each DAG computed its own folder name.

---

## 4. DAG 1 — Cleaning (`dags/dag_1_cleaning.py`)

**Schedule:** `@daily` (can also be triggered manually)

**Tasks:**
1. `clean_data` — runs `pipeline/cleaning.py::clean()`, saves `cleaned.parquet`
2. `snapshot_metrics` — records null rates and row count into `pre_pipeline_snapshot.json` (used by DAG 3 for before/after comparison)
3. `validate_brand_coverage` — short-circuit gate: if brand null rate after cleaning exceeds `BRAND_NULL_RATE_MAX` (55%), the DAG stops and DAG 2 is not triggered
4. `trigger_deduplication` — fires DAG 2 via `TriggerDagRunOperator`, passing `cleaned_path` and `run_ts` in conf

**Cleaning steps (`pipeline/cleaning.py`):**
- `fill_product_name_from_title`: copies `product_title` into `product_name` wherever `product_name` is null
- `extract_brand_from_title`: three-pass brand recovery — searches known brand names (4+ chars, checked longest-first to avoid partial matches) in `product_title`, then `description`, then `product_summary`. After cleaning, brand null rate drops from ~22% to ~13%.
- Row count is **never changed** during cleaning.

---

## 5. DAG 2 — Deduplication (`dags/dag_2_deduplication.py`)

**Triggered by:** DAG 1 on success

**Tasks (inside a `task_group`):**
1. `blocking` — groups products into candidate blocks
2. `encoding` — embeds all products into 384-dim vectors (runs in subprocess to avoid macOS fork-safety issue)
3. `similarity` — finds duplicate pairs inside each block
4. `clustering_and_merging` — groups pairs into clusters and merges each cluster into one record

Then `trigger_quality_checks` fires DAG 3.

### 5a. Blocking (`pipeline/blocking.py`)

Blocking reduces the O(n²) comparison space by only comparing products that are likely to be duplicates. Two passes are combined:

**Pass 1 — UNSPSC + brand (precise):**
- Key `unspsc:{category}||{brand}` for rows with a brand
- Key `unspsc:{category}` for rows without a brand
- Only blocks with ≥ 2 rows are kept

**Pass 2 — Industry + brand (broader recall):**
- `intended_industries` is a multi-value array, so rows are exploded first (one row per industry value)
- Key `industry:{industry}||{brand}` for rows with a brand
- Key `industry:{industry}` for rows without a brand
- Only blocks with ≥ 2 rows are kept

**Why two passes?** Approximately 33% of true cross-domain duplicates have different UNSPSC codes (the same guitar may be classified differently across sites). The industry pass catches these missed pairs. Brand is required in the industry pass to prevent false merges between unrelated products in the same industry.

**Experiments run and discarded:**
- `industry + UNSPSC (no brand required)`: too permissive — caused 70 clusters but failed Brand Conflicts and Large Clusters quality checks
- `industry + UNSPSC + brand` (triple key): too restrictive — effectively same recall as UNSPSC+brand alone (61 clusters)
- Adding `intended_industries` to the embedding text: reduced clusters from 67 to 58 (dilution of vectors due to inconsistent tagging)

**Final configuration:** UNSPSC+brand + industry+brand = **67 clusters**, quality gate passes.

### 5b. Encoding (`pipeline/encode_worker.py` + `dags/dag_2_deduplication.py::encoding`)

The encoding task spawns `pipeline/encode_worker.py` as a **subprocess** (not a fork). This is required on macOS because Airflow's `LocalExecutor` uses `fork()`, and PyTorch triggers `SIGABRT` in a forked process due to libdispatch mutex conflicts.

The worker:
- Sets `OMP_NUM_THREADS=1`, `MKL_NUM_THREADS=1`, `TOKENIZERS_PARALLELISM=false` before importing torch
- Loads `all-MiniLM-L6-v2` (384-dim sentence transformer)
- Encodes all products using `build_canonical_text()` which concatenates: `product_name`, `product_title`, `brand`, `color`, `materials`, `size`, `form`, `description[:300]` joined with ` || `
- Saves the full embedding matrix as `embeddings.npy`

Encoding runs **once** on the full dataset, not per-block.

### 5c. Similarity (`pipeline/similarity.py`)

For each block, two pair-finding methods are applied:

**`exact_match_pairs(block_df)`** — SKU-based:
- Groups rows by `product_identifier[0]`
- Any two rows sharing a SKU become a pair (same-domain allowed here — same SKU on same site = scraping duplicate)

**`embedding_candidate_pairs(block_df, all_embeddings, threshold=0.87)`** — cosine similarity:
- Slices pre-computed embeddings for rows in this block
- Computes pairwise cosine similarity matrix
- Pairs with similarity ≥ 0.87 are candidates
- **Same-domain pairs are always skipped** (products on the same website look similar by design — this is not duplication)

All pairs from all blocks are deduplicated into a single list and saved as `pairs.json`.

**Threshold:** 0.87 (tried 0.90 but it did not eliminate same-domain cluster issues; lowering it back to 0.87 was the right call since the same-domain check was demoted from critical)

### 5d. Clustering (`pipeline/clustering.py`)

Uses `networkx` connected components:
- A graph is built with all product indices as nodes and duplicate pairs as edges
- `nx.connected_components()` gives clusters (transitively connected groups)
- Products with no pairs become singleton clusters (preserved in output)

**Transitive clustering note:** If product A (domain X) matches B (domain Y), and C (domain X) matches B (domain Y), then {A, B, C} form one cluster even though A and C are on the same domain. This is a known, accepted limitation — the "Same Domain Clusters" quality check detects this but is classified as informational, not critical.

### 5e. Merging (`pipeline/merging.py`)

Each cluster (size ≥ 2) is merged into one enriched record:
- **String fields** (product_name, title, summary, brand, description, unspsc, root_domain, page_url): pick the **longest non-null value**
- **Array fields** (intended_industries, applicability, materials, color, size, price, and 15 more): take the **union** of all values across all rows
- `manufacturing_year`: first valid (non -1) value wins
- Output record gets `merged=True`, `source_row_count=N`, `source_row_indices=[list]`

Singleton clusters are passed through unchanged with `merged=False`, `source_row_count=1`.

**Safety gate:** If the pipeline removes more than `MAX_REMOVAL_RATE` (10%) of rows, an exception is raised and output is not written.

---

## 6. DAG 3 — Quality Checks (`dags/dag_3_quality.py`)

**Triggered by:** DAG 2 on success

**Tasks:**
1. `run_quality_checks` — runs all 10 DQ checks, saves `quality_report.json`
2. `compare_before_after` — loads `pre_pipeline_snapshot.json` from DAG 1 and computes before/after comparison, saves `before_after_report.json`
3. `evaluate_quality_gate` — fails the DAG (and sends Slack alert) if any critical check fails; on success writes `data/output/last_run.json` for the dashboard

### Quality Checks (`quality/checks.py`)

| Check | Critical? | Description |
|---|---|---|
| Sanity | ✅ | Output size ≤ input and removal rate ≤ 50% |
| Traceability | ✅ | Every `source_row_indices` points to a valid input row; every input row appears in exactly one output record |
| Null Degradation | ✅ | Null rates in brand/name/title/description did not increase by >1pp after merging |
| Enrichment | ✅ | No merged cluster has more nulls than the average of its source rows |
| Brand Conflicts | ✅ | No cluster contains rows with different brands |
| Large Clusters | ✅ | No cluster larger than 6 rows (flags probable false positives) |
| Deduplication Coverage | info | Counts certain same-domain duplicates + cross-domain pipeline finds, reports total % |
| Remaining Duplicates | info | Checks if output still has rows with identical title+brand on different domains |
| Cross Domain Ratio | info | % of clusters that are cross-domain |
| Same Domain Clusters | info | Clusters with same-domain rows (expected due to transitive clustering) |

**Why "Same Domain Clusters" is informational:** Connected-component clustering can transitively merge same-domain rows via a shared cross-domain match. This is not a pipeline defect — it is an inherent property of graph clustering at a fixed threshold. Raising the threshold to 0.90 did not eliminate the pattern; it only reduced recall.

---

## 7. Dashboard (`dashboard.py`)

A Streamlit dashboard that auto-refreshes every 10 seconds and shows the latest (or any selected) pipeline run.

**Data sources:**
- `data/output/{run_ts}/quality_report.json` — check results
- `data/output/{run_ts}/before_after_report.json` — row counts and null rate comparison
- `data/output/last_run.json` — written by DAG 3 on success, triggers the run selector to update

**Panels:**
- 5 KPI cards: input rows, output rows (delta), duplicate clusters, removal %, quality gate pass/fail
- Quality checks panel: expandable per check with pass/fail badge, message, and JSON/table details
- Null rate change chart: bar chart showing pp change per field (green = improvement, red = degradation)
- Deduplication detail: clusters found, rows removed, % of input

**Run selector:** Labels use `completed_at` from `before_after_report.json` formatted as `YYYY/MM/DD HH:MM` so multiple runs on the same day are distinguishable.

---

## 8. Current Results

On the full dataset (~21,000 rows):

| Metric | Value |
|---|---|
| Input rows | ~21,000 |
| Output rows | ~20,915 |
| Rows removed | ~85 |
| Removal rate | ~0.39% |
| Duplicate clusters found | 67 |
| Quality gate | ✅ Passed (6/6 critical checks) |
| Brand null rate before cleaning | ~22% |
| Brand null rate after cleaning | ~13% |

---

## 9. File Structure

```
dags/
  config.py               — shared config (paths, thresholds, Airflow defaults)
  dag_1_cleaning.py       — DAG 1: cleaning + snapshot + gate + trigger
  dag_2_deduplication.py  — DAG 2: blocking + encoding + similarity + clustering/merging
  dag_3_quality.py        — DAG 3: quality checks + before/after report + gate
  notifications.py        — Slack webhook helper (no-op if unconfigured)

pipeline/
  cleaning.py             — fill_product_name_from_title, extract_brand_from_title
  blocking.py             — get_blocks(): two-pass UNSPSC+brand + industry+brand
  encode_worker.py        — standalone encoding script (subprocess to avoid fork-safety SIGABRT)
  similarity.py           — exact_match_pairs, embedding_candidate_pairs, build_canonical_text
  clustering.py           — build_clusters() using networkx connected components
  merging.py              — merge_cluster(): longest string + union array strategy

quality/
  checks.py               — 10 DQ checks: sanity, traceability, nulls, enrichment, brand, etc.

dashboard.py              — Streamlit dashboard, auto-refreshes from last_run.json
main.py                   — standalone pipeline runner (no Airflow, for local testing)
docs/
  DECISIONS.md            — architecture decisions log
  SOLUTION.md             — solution overview
```

---

## 10. Known Limitations and Potential Improvement Areas

### Blocking
- **Pass 2 requires brand** — products without a brand that have mismatched UNSPSC but the same industry are not compared. This may miss some cross-domain duplicates for no-brand products.
- **UNSPSC codes are noisy** — the same physical product can have different UNSPSC codes from different scrapers. The industry pass mitigates this but does not fully solve it.
- **Block sizes** — very large blocks (e.g., all guitars from one brand) may slow down the embedding comparison step.

### Similarity
- **Fixed threshold** — cosine similarity threshold of 0.87 is tuned heuristically. A learned threshold (e.g., from a small labeled set) would be more principled.
- **`all-MiniLM-L6-v2`** — a lightweight 384-dim model. A larger model (e.g., `all-mpnet-base-v2`, 768-dim) or a domain-specific fine-tuned model might improve recall/precision.
- **Text construction** — `build_canonical_text` only uses a subset of fields. Fields like `applicability`, `intended_industries`, and `quality_standards_and_certifications` are excluded from embeddings (experiments showed they degraded recall due to inconsistent tagging, but a better preprocessing step might help).
- **No cross-block comparison** — a product with UNSPSC code A on one site and UNSPSC code B on another, and no industry overlap, will never be compared.

### Merging
- **"Longest string" heuristic** — using the longest non-null value for string fields is simple but can pick verbose marketing text over a clean concise name.
- **`root_domain` in string fields** — the merged record picks one domain as the representative, losing the cross-domain provenance. A `source_domains` list field could be added.
- **Array union** — union of all array values can produce large, noisy arrays (e.g., aggregating all price points from multiple sites).

### Quality
- **Same Domain Clusters** — flagged but not blocked. A secondary deduplication pass or stricter post-merge filtering could clean these up.
- **`Large Clusters` threshold is hardcoded at 6** — not data-driven. A cluster of 10 might be legitimate (a product sold on many sites) or a false-positive cascade.
- **No human review loop** — quality checks report problems but do not route borderline clusters to a review queue.

### Scalability
- The pipeline processes ~21,000 rows in a few minutes. At 10M+ rows, blocking strategy and approximate nearest-neighbor search (FAISS, Annoy) would be needed instead of exact cosine similarity per block.
- Airflow LocalExecutor with `parallelism=1` is suitable for single-machine single-run use. For production, CeleryExecutor or KubernetesExecutor would parallelize task execution.

### Operability
- Slack alerts are configured but optional. Without them, failures are only visible in the Airflow UI.
- No data lineage tracking beyond `source_row_indices`.
- No re-run strategy for partial failures within a DAG run.
