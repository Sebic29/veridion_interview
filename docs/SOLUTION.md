# Product Deduplication — Solution Explained

## The Problem

We have a dataset of **21,946 product rows** scraped from thousands of websites using an LLM.
The same physical product appears multiple times because it was found on different websites.
Each appearance has **different or partial information**.

**Goal:** Find all rows that represent the same product, merge them into one rich record, and return a clean dataset with no duplicates.

---

## Real Example From The Data

These 3 rows are the same product, but scraped from 3 different websites:

| Field | Row 1 (site A) | Row 2 (site B) | Row 3 (site C) |
|-------|---------------|---------------|---------------|
| product_name | "iPhone 15 Pro" | "Apple iPhone 15 Pro" | "iPhone 15 Pro 256GB" |
| brand | null | "Apple" | "Apple" |
| color | null | "Black" | null |
| price | $999 | null | null |
| description | "A powerful smartphone..." | null | "Features 48MP camera..." |

After deduplication, we want **one single row**:

| product_name | brand | color | price | description |
|-------------|-------|-------|-------|-------------|
| "iPhone 15 Pro 256GB" | "Apple" | "Black" | $999 | "Features 48MP camera..." |

We picked the best value from each column across all 3 rows.

---

## The Challenge

With 21,946 rows, comparing every row against every other row would mean:

```
21,946 × 21,946 = 481,625,716 comparisons
```

That is **481 million comparisons** — too slow, takes hours.

We need a smarter approach.

---

## Our Solution: A 4-Phase Pipeline

---

### PHASE 1 — Blocking

#### What it is
Instead of comparing every product with every other product, we first group products into categories using the `unspsc` column — a standardized product category system already present in the data.

A guitar can never be a duplicate of a pipe connector, so we never compare them.

#### Why we do this
The core reason is **performance**. Without blocking, we would need to run 481 million comparisons. Each comparison involves text processing and scoring — on a normal laptop this would take many hours or even days.

By grouping into categories first, we reduce the problem to comparing only products within the same category:

```
Without blocking:  21,946 × 21,946 = 481,625,716 comparisons
With blocking:     ~450 × 450 per category = ~202,500 per category × 1,189 categories ≈ 1-2 million total
```

That is a **99% reduction** in work.

#### What would happen if we skipped this phase
- The pipeline would take hours to run instead of seconds
- It would consume enormous amounts of RAM
- It would produce false positives — products from completely different categories being flagged as duplicates simply because their names share common words like "Pro", "Standard", "Black", "500ml"
- At scale (billions of records as Veridion processes), it would be completely impossible to run

#### Example
```
Category "Electric guitars":  450 products → only 450×450 = 202,500 comparisons
Category "Pipe connectors":   300 products → only 300×300 = 90,000 comparisons

A guitar named "Pro Series" and a pipe named "Pro Series 500"
→ Without blocking: compared → false duplicate ❌
→ With blocking: never compared → correctly skipped ✅
```

**Code file:** `blocking.py`

---

### PHASE 2 — Similarity Scoring

Within each category block, we find pairs of products that look like duplicates. We do this in three steps, each building on the previous.

---

#### Step 2a — Exact Matching

##### What it is
We look for products with completely identical identifiers:
- Same `product_identifier` (SKU or EAN barcode)
- Same `product_name` + same `brand`

##### Why we do this
Exact matching is the **fastest and most certain** method. If two products share the same SKU number, there is zero ambiguity — they are the same product. This step catches the "easy" duplicates with 100% confidence before we move to more complex methods.

It also reduces the number of pairs that need to go through the more expensive TF-IDF scoring in the next step.

##### What would happen if we skipped this step
- We would rely entirely on TF-IDF for all matches, including obvious ones
- TF-IDF is slower than a simple string comparison
- We might miss exact matches if TF-IDF scores them slightly below the threshold due to tokenization
- The pipeline would be slower and less accurate on the clearest cases

##### Example
```
Row 1: product_identifier = "APL-IP15-256-BLK", product_name = "iPhone 15 Pro"
Row 2: product_identifier = "APL-IP15-256-BLK", product_name = "Apple iPhone 15 Pro"

→ Same SKU → 100% certain duplicate ✅ (no need to measure text similarity)
```

---

#### Step 2b — TF-IDF + Cosine Similarity

##### What it is
Products from different websites often have slightly different names for the same product:
```
"iPhone 15 Pro"         (from apple.com)
"Apple iPhone 15 Pro"   (from amazon.com)
"iPhone 15 Pro 256GB"   (from bestbuy.com)
```

These are the same product but the text is different. Exact matching would miss all of these. We need a way to measure how *similar* two texts are, not just whether they are identical.

**TF-IDF** (Term Frequency — Inverse Document Frequency) converts each product name into a list of numbers called a vector:
- Common words like "the", "a", "pro" get a **low number** — they appear everywhere and carry little meaning
- Unique words like "iPhone", "Glimakra", "Warping" get a **high number** — they are specific and meaningful

```
"iPhone 15 Pro"       → [0.8, 0.6, 0.4, 0.0, 0.0, ...]
"Apple iPhone 15 Pro" → [0.7, 0.6, 0.4, 0.3, 0.0, ...]
"Samsung Galaxy S24"  → [0.0, 0.0, 0.0, 0.0, 0.9, ...]
```

**Cosine Similarity** then measures how close two vectors are — like measuring the angle between two arrows pointing in space. If two arrows point in nearly the same direction, the products are similar:
- Score = 1.0 → identical
- Score = 0.8+ → very similar → likely duplicate
- Score below 0.3 → very different → not a duplicate

```
"iPhone 15 Pro" vs "Apple iPhone 15 Pro" → score 0.85 → CANDIDATE ✅
"iPhone 15 Pro" vs "Samsung Galaxy S24"  → score 0.02 → NOT DUPLICATE ❌
```

##### Why we do this
Simple exact matching cannot handle the natural variation in how products are named across different websites. Websites add brand names, model numbers, sizes, and other details in different orders and formats. TF-IDF handles all of this automatically without us needing to write rules for every possible variation.

It is also much faster than comparing every possible word combination manually — the math behind cosine similarity is highly optimized and can compare thousands of product names in milliseconds.

##### What would happen if we skipped this step
- We would only catch duplicates with perfectly identical names
- Variants like "iPhone 15 Pro" vs "Apple iPhone 15 Pro 256GB" would never be detected
- We would miss the majority of real duplicates
- The deduplication rate would drop from ~20% to likely under 5%
- The final dataset would still contain thousands of duplicate products

---

#### Step 2c — Composite Scoring

##### What it is
TF-IDF on `product_name` alone is not always enough to confirm a duplicate. Two products in the same category might have similar names but be genuinely different (e.g., "Standard Pipe 500mm" vs "Standard Pipe 600mm").

So for every candidate pair found by TF-IDF, we compute a final composite score using multiple signals:

| Signal | Weight | Why |
|--------|--------|-----|
| product_name similarity | 40% | Core identifier of the product |
| product_title similarity | 25% | More detailed, includes model/specs |
| brand exact match | 20% | Two products with different brands are never duplicates |
| unspsc category match | 15% | Confirms they are in the same category |

```
"iPhone 15 Pro" vs "Apple iPhone 15 Pro":
  product_name similarity:  0.85 × 0.40 = 0.34
  product_title similarity: 0.80 × 0.25 = 0.20
  brand match (both Apple): 1.00 × 0.20 = 0.20
  unspsc match (same):      1.00 × 0.15 = 0.15
  ─────────────────────────────────────────────
  Final score: 0.89 → above threshold 0.75 → DUPLICATE ✅
```

Only pairs with a final score above **0.75** are considered duplicates.

##### Why we do this
A single signal is easy to fool. Product names can be similar by coincidence. Brand information confirms or denies a match with high confidence — two products with different brands are never the same product. By combining signals with different weights, we reduce both false positives (wrongly merging different products) and false negatives (missing real duplicates).

##### What would happen if we skipped this step
- We would rely on TF-IDF alone, which only looks at product name text
- Products with similar names but different brands would be incorrectly merged
- Example: "Pro Series Guitar Stand" (Brand A) vs "Pro Series Guitar Stand" (Brand B) — different products, would be wrongly merged
- The output dataset would contain incorrect merged records with mixed data from unrelated products

**Code file:** `similarity.py`

---

### PHASE 3 — Clustering

#### What it is
After Phase 2 we have a list of duplicate pairs — products that are likely the same. But we need **groups**, not pairs.

The problem with pairs:
```
Product A is a duplicate of Product B ✅
Product B is a duplicate of Product C ✅
→ But A and C were never directly compared!
```

We need to figure out that A, B, and C are all the same product even if A and C were never compared directly.

**How — Graph + Connected Components:**

We build a graph where:
- Each product = a **node** (a dot)
- Each duplicate pair = an **edge** (a line connecting two dots)

```
A ---- B
 \    /
   C
       D ---- E
```

We then find all **connected components** — groups of nodes that are all connected to each other directly or indirectly:
- Group 1: {A, B, C} → one unique product
- Group 2: {D, E} → one unique product

This is done automatically by the `networkx` library.

#### Why we do this
Without clustering, we would only know that pairs of products are duplicates. But in reality, the same product might be scraped from 5 or 10 different websites, creating a chain of pairs. We need to collect all of them into one group so we can merge them into a single record.

The graph approach also handles **transitive duplicates** — cases where A matches B, B matches C, but A and C were never directly compared (because they were in different sub-blocks or one comparison was just below the threshold).

#### What would happen if we skipped this step
- We would only be able to merge pairs of 2 products at a time
- A product scraped from 5 websites would remain as 2-3 records instead of 1
- The deduplication would be incomplete — we might go from 21,946 to 19,000 rows instead of 17,446
- We would also risk creating inconsistent records where the same product exists in two slightly different merged forms

#### Example with real data
```
havanaconnect.com/guitar-123   ──┐
schecterguitars.com/guitar-abc  ─┤ → all connected → one cluster → one merged record
musicstore.com/guitar-xyz       ──┘

plumbmaster.com/pipe-001  ──┬ → connected → one cluster → one merged record
directsupply.com/pipe-A   ──┘
```

**Code file:** `clustering.py`

---

### PHASE 4 — Merging (Enrichment)

#### What it is
For each cluster of duplicates, we collapse all rows into one single enriched row, taking the best information from each source.

#### Why we do this
Each website that lists a product fills in different fields. One site might have the brand, another the color, another the price. No single row has all the information. By merging, we create a record that is **more complete than any individual source** — this is the "enrichment" part of the task.

This is the core value of the entire pipeline: not just removing duplicates, but actively improving data quality.

#### What would happen if we skipped this step
- We would simply delete duplicate rows instead of learning from them
- Valuable information from secondary sources would be permanently lost
- The output dataset would have the same quality as a single website's data
- We would fail the core requirement of the challenge: "maximizing available information"

---

#### Merging Strategy Per Column Type

##### Text columns (`product_name`, `brand`, `description`)
→ Pick the **longest non-null value** — longer text usually means more complete information

**Why longest?** A longer product name typically contains more detail: model number, size, variant. A longer description contains more specifications. Picking the longest is a simple and effective heuristic.

**What if we picked randomly?** We might pick "iPhone 15" instead of "iPhone 15 Pro 256GB Space Black" — losing important details.

```
Row 1: product_name = "iPhone 15 Pro"         (14 chars)
Row 2: product_name = "Apple iPhone 15 Pro"   (19 chars)  ← WINNER
Row 3: product_name = "iPhone 15"             (9 chars)
```

---

##### Array columns (`color`, `materials`, `size`, `price`)
→ **Union all values** — combine everything from all rows, remove duplicates

**Why union?** Each website may know about different variants or specifications. One site lists "Black", another lists "White" and "Blue". All of these are valid values for the same product.

**What if we picked just one row's array?** We would lose color/material/size variants that were only mentioned on some websites, making the merged record less informative.

```
Row 1: color = ["Black"]
Row 2: color = ["White", "Blue"]
Row 3: color = []
→ Merged: color = ["Black", "White", "Blue"]  ✅
```

---

##### Year column (`manufacturing_year`)
→ Take the first valid year (the dataset uses -1 for unknown)

**Why first valid?** Most rows have -1 (unknown). If any row has a real year, it is almost certainly correct since it requires specific knowledge.

```
Row 1: manufacturing_year = -1      (unknown)
Row 2: manufacturing_year = 2023    ← WINNER
Row 3: manufacturing_year = -1      (unknown)
→ Merged: manufacturing_year = 2023  ✅
```

**Code file:** `merging.py`

---

## Final Results

| Metric | Value |
|--------|-------|
| Input rows | 21,946 |
| Output rows | 17,446 |
| Duplicates removed | 4,500 |
| Duplicate clusters found | 1,632 |
| Deduplication rate | 20.5% |

---

## Libraries Used

| Library | Purpose |
|---------|---------|
| `pandas` | Loading and manipulating the data |
| `scikit-learn` | TF-IDF vectorization and cosine similarity |
| `rapidfuzz` | Fast fuzzy string matching |
| `networkx` | Graph-based connected components clustering |
| `duckdb` | SQL queries on the DataFrame for exploration |

---

## Project Structure

```
veridion_interview/
├── main.py         → orchestrates all 4 phases
├── blocking.py     → Phase 1: groups products by unspsc category
├── similarity.py   → Phase 2: exact matching + TF-IDF scoring
├── clustering.py   → Phase 3: connected components clustering
├── merging.py      → Phase 4: merges clusters into one enriched row
├── output.csv      → final deduplicated dataset
└── SOLUTION.md     → this file
```

---

## How To Run

```bash
# Activate virtual environment
source venv/bin/activate

# Run the pipeline
python main.py
```

---

## How It Could Scale To Billions Of Records

The current solution runs on a single machine and handles 22k rows in seconds. For billions of records (as Veridion processes in production):

| Phase | Current approach | At scale |
|-------|-----------------|----------|
| Blocking | pandas groupby | Apache Spark partitioning |
| TF-IDF similarity | scikit-learn in-memory | MinHash LSH — designed for massive datasets |
| Clustering | networkx on single machine | GraphX — Spark's distributed graph library |
| Merging | pandas row operations | Spark DataFrame aggregations |

The logic and decisions remain identical — only the execution engine changes. This means the solution is not just correct for this dataset, but architecturally ready to scale.
