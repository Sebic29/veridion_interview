# Design Decisions & Reasoning

This document explains every decision made in the pipeline, why it was made, and what the alternatives were.

---

## Decision 1 — Why we use `unspsc` for blocking

### What is blocking?
Blocking is the process of splitting all 21,946 products into smaller groups before comparing them. Instead of comparing every product with every other product (481 million comparisons), we only compare products within the same group.

### Why `unspsc`?
A good blocking column must:
1. Group products that **could be duplicates** together
2. **Never separate** two products that are actually duplicates
3. Have **enough distinct values** to reduce the comparison space significantly

`unspsc` fits all three requirements:

| Reason | Detail |
|--------|--------|
| Standardized system | UNSPSC = United Nations Standard Products and Services Code — a controlled vocabulary, not free text |
| 1,514 distinct values | Splits 21,946 rows into 1,514 groups — huge reduction in comparisons |
| 0% null values | Every single row has a value — no data is lost |
| Logically sound | A guitar and a pipe connector are genuinely never the same product |

### Why other columns were rejected

| Column | Why not use it for blocking |
|--------|----------------------------|
| `brand` | 67% null — most rows would be ungrouped |
| `product_name` | Too generic — "Pro Series" appears across hundreds of categories |
| `root_domain` | Wrong direction — we want cross-site duplicates, not same-site |
| `product_identifier` | Only 8.5% filled — useless for blocking |

### Result
Going from 481 million comparisons down to roughly 1-2 million — a **99% reduction**.

---

## Decision 2 — Why we do NOT use `root_domain` for blocking

### The question
Could we block by `root_domain` (the website the product was scraped from)?

### The answer — No
The whole point of deduplication is to find the same product **across different websites**. If we block by `root_domain`, we would only compare products from the same website:

```
AC Adapter — amazon.com    → Block "amazon.com"
AC Adapter — bestbuy.com   → Block "bestbuy.com"
```

These two would never be compared — but they are exactly the duplicates we are looking for.

### How `root_domain` could still be useful
`root_domain` can be used as a **negative signal** in scoring. Two products from the same domain are very unlikely to be duplicates — a website rarely lists the same product twice. So same domain → lower duplicate score.

---

## Decision 3 — Why we use exact matching before TF-IDF

### The approach
Before running TF-IDF (which is computationally heavier), we first check for exact matches:
- Same `product_identifier` (SKU/EAN barcode) → 100% certain duplicate
- Same `product_name` + same `brand` → very high confidence duplicate

### Why do this first?
1. **Speed** — a simple string comparison is thousands of times faster than TF-IDF
2. **Certainty** — exact matches are 100% confident, no threshold needed
3. **Reduces TF-IDF workload** — fewer pairs need expensive scoring

### What would happen if we skipped exact matching?
- We would rely entirely on TF-IDF for all matches, including obvious ones
- We might miss exact matches if TF-IDF scores them slightly below the threshold due to tokenization
- The pipeline would be slower and slightly less accurate

---

## Decision 4 — Why we use TF-IDF + Cosine Similarity

### The problem it solves
Products from different websites have the same product written differently:
```
"Schecter C-1 Classic"          (from havanaconnect.com)
"Schecter C-1 Classic Guitar"   (from schecterguitars.com)
```
Exact matching would miss these entirely.

### Why TF-IDF specifically?
TF-IDF converts product names into vectors of numbers where:
- **Common words** ("the", "a", "pro") get a low score — not useful for identifying a specific product
- **Unique words** ("Schecter", "Warping", "iPhone") get a high score — very useful for identification

Cosine similarity then measures how close two vectors are — the closer, the more similar the products.

### Why not other approaches?

| Approach | Why not chosen |
|----------|---------------|
| Simple word overlap | Does not weight important words vs common words |
| Levenshtein distance | Works character by character — "iPhone 15" vs "iPhone 16" would score very high even though they are different products |
| Sentence transformers (AI embeddings) | More accurate but much slower and requires a large model download — overkill for product names |

### Threshold choice — 0.80 for candidates, 0.75 for final score
- Too high (e.g. 0.95) → misses duplicates with slight name variations
- Too low (e.g. 0.50) → creates too many false positives, wrong products get merged
- 0.80 / 0.75 is the sweet spot found by testing on the actual data

---

## Decision 5 — Why we use a composite score with 4 signals

### The problem with one signal alone
TF-IDF on `product_name` alone is not reliable enough:
```
"Pro Guitar Stand" (Brand A) vs "Pro Guitar Stand" (Brand B)
→ TF-IDF score: 1.00 → would be marked as duplicate
→ But they are different products from different brands!
```

### The 4 signals and their weights

| Signal | Weight | Reasoning |
|--------|--------|-----------|
| `product_name` similarity | 40% | Core identifier of the product |
| `product_title` similarity | 25% | More detailed, includes model and specs |
| `brand` exact match | 20% | Two products with different brands are never duplicates |
| `unspsc` match | 15% | Confirms same category |

### Why brand gets 20% weight
Brand is a **hard negative signal** — if two products have different brands, they are definitely not the same product. Giving brand 20% weight means a brand mismatch can push a score below the 0.75 threshold even if the names are very similar.

### What would happen without composite scoring?
- Products with similar names but different brands would be incorrectly merged
- The output would contain records with mixed data from unrelated products
- Data quality would be worse than the input

---

## Decision 6 — Why we use Connected Components for clustering

### The problem with pairs
Phase 2 gives pairs. But the same product might appear on 5 websites:
```
Row A matches Row B
Row B matches Row C
Row C matches Row D
```
We need to group A, B, C, D into one cluster — even if A and D were never directly compared.

### Why Connected Components?
Connected Components is a graph algorithm that finds all groups of connected nodes automatically. It handles **transitive duplicates** — A and D end up in the same cluster because they are connected through B and C.

### Alternative approaches considered

| Approach | Why not chosen |
|----------|---------------|
| Simple pair grouping | Cannot handle chains — A+B and B+C would remain as two separate pairs |
| K-means clustering | Requires knowing the number of clusters in advance — we don't know how many unique products exist |
| DBSCAN | Works on numeric vectors, not on pairs of matches |

---

## Decision 7 — Why same `unspsc` + different `product_name` cross-category duplicates are not detected

### The known limitation
If the same product is scraped twice and the LLM assigned different `unspsc` categories each time:

```
AC Adapter → "Computer accessories"
AC Adapter → "Printer and photocopier accessories"
```

These end up in different blocks and are never compared — our pipeline misses them.

### Why we accepted this limitation
1. **Safety over recall** — it is better to miss a few duplicates than to incorrectly merge two different products
2. **The LLM categorization is usually consistent** — most products get the same category across sources
3. **Complexity vs benefit** — adding cross-category comparison would significantly increase runtime for a small number of additional matches

### How it could be fixed in a future version
After the main pipeline, add a secondary pass:
1. Group products by `product_name` across all categories
2. Only compare products with identical names but different `unspsc`
3. Use stricter scoring (threshold 0.90+) since category mismatch is already a red flag

---

## Decision 8 — Why we pick the longest string when merging

### The strategy for text fields
When merging a cluster, for text columns (`product_name`, `brand`, `description`) we pick the longest non-null value.

### Why longest?
A longer product name or description typically contains **more information**:
```
"Schecter C-1"                  (13 chars) — missing model details
"Schecter C-1 Classic Guitar"   (28 chars) — more complete ← WINNER
```

### Edge cases and limitations
- A longer string is not always better — "This is a product" (18 chars) is worse than "iPhone 15 Pro" (13 chars)
- For a production system, a smarter approach would use NLP to pick the most informative description
- For this challenge, longest is a practical and explainable heuristic that works well in most cases

---

## Decision 9 — Why we union array fields instead of picking one

### Array fields in the dataset
Columns like `color`, `materials`, `size`, `price` are arrays — each row can have multiple values.

### The strategy — union all values
```
Row 1: color = ["Black"]
Row 2: color = ["White", "Blue"]
Row 3: color = []
→ Merged: color = ["Black", "White", "Blue"]
```

### Why union?
Each website may know about different variants of the same product. One site sells the Black version, another sells White and Blue. All of these are valid values for the same product — combining them gives a more complete picture.

### Why not pick just one row's array?
We would lose variant information that was only mentioned on some websites, making the merged record less informative than it could be.

---

## Summary of all decisions

| Decision | Choice made | Key reason |
|----------|------------|------------|
| Blocking column | `unspsc` | 0% null, 1,514 distinct values, logically sound |
| Not blocking on | `root_domain` | Would prevent cross-site comparison |
| First step in scoring | Exact matching | Fast, 100% certain |
| Text similarity method | TF-IDF + Cosine | Handles name variations, fast, no model needed |
| Similarity threshold | 0.75 final / 0.80 TF-IDF | Balances precision vs recall |
| Multi-signal scoring | 4 signals combined | Prevents false positives from name-only matching |
| Clustering algorithm | Connected Components | Handles transitive duplicates automatically |
| String merging | Pick longest | Simple, explainable, works well in practice |
| Array merging | Union all values | Maximizes information from all sources |
| Cross-category duplicates | Not handled | Safety over recall — better to miss than to wrong-merge |
