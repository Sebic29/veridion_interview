import re
import pandas as pd


def _title_prefix(title: str, n: int = 3) -> str:
    """Return the first n lowercase alpha-numeric words from a title."""
    words = re.findall(r"[a-z0-9]+", title.lower())
    return " ".join(words[:n])


def get_blocks(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """
    Split the product catalog into candidate groups for comparison.

    Three blocking passes are combined so duplicates with mismatched UNSPSC codes
    or mismatched industry labels are still compared:

    Pass 1 — UNSPSC-based (precise):
      - Has brand  → "unspsc:{category}||{brand}"
      - No brand   → "unspsc:{category}"

    Pass 2 — Industry-based (broader recall):
      - Has brand  → "industry:{industry}||{brand}"
      - No brand   → "industry:{industry}"

    Pass 3 — Title-prefix + brand (catch-all):
      Catches cross-domain duplicates where both UNSPSC and industry differ but
      the product title shares the same first 3 words and the same brand.
      - Requires ≥ 2 words in the prefix.
      - Brand is required for the same reason.

    Parameters
    ----------
    df : pd.DataFrame
        Cleaned product dataframe. Expected columns: unspsc, brand, intended_industries,
        product_title.

    Returns
    -------
    dict[str, pd.DataFrame]
        Block key → sub-dataframe of products in that block. The original row
        index is preserved in the "index" column for traceability.
    """
    blocks = {}

    # ── Pass 1: UNSPSC + brand ────────────────────────────────────────────────
    for category, category_group in df.groupby("unspsc"):
        if category == "Other":
            continue
        has_brand = category_group[category_group["brand"].notna()]
        no_brand  = category_group[category_group["brand"].isna()]

        for brand, brand_group in has_brand.groupby("brand"):
            key = f"unspsc:{category}||{brand}"
            if len(brand_group) > 1:
                blocks[key] = brand_group.reset_index(drop=False)

        if len(no_brand) > 1:
            blocks[f"unspsc:{category}"] = no_brand.reset_index(drop=False)

    # ── Pass 2: intended_industries + brand ──────────────────────────────────
    # Catches duplicates where UNSPSC codes differ across sites but both agree
    # on the high-level industry and brand. Brand is required to prevent false
    # merges between different products in the same industry.
    if "intended_industries" in df.columns:
        df_exploded = df.copy()
        df_exploded["_industry"] = df_exploded["intended_industries"].apply(
            lambda x: list(x) if hasattr(x, "__iter__") and not isinstance(x, str) and len(x) > 0 else None
        )
        df_exploded = df_exploded[df_exploded["_industry"].notna()]
        df_exploded = df_exploded.explode("_industry")

        has_brand = df_exploded[df_exploded["brand"].notna()]
        no_brand  = df_exploded[df_exploded["brand"].isna()]

        for (industry, brand), group in has_brand.groupby(["_industry", "brand"]):
            key = f"industry:{industry}||{brand}"
            if len(group) > 1:
                blocks[key] = group.reset_index(drop=False)

        for industry, group in no_brand.groupby("_industry"):
            key = f"industry:{industry}"
            if len(group) > 1:
                blocks[key] = group.reset_index(drop=False)

    # ── Pass 3: title-prefix + brand ─────────────────────────────────────────
    # Catches cross-domain duplicates where UNSPSC label AND industry both differ
    # but the product title shares the same first 3 words. Brand is required to
    # avoid merging different products with generic title prefixes.
    if "product_title" in df.columns:
        has_brand_title = df[df["brand"].notna() & df["product_title"].notna()].copy()
        has_brand_title["_title_prefix"] = has_brand_title["product_title"].apply(
            lambda t: _title_prefix(str(t))
        )
        # filter out degenerate prefixes (< 2 words)
        has_brand_title = has_brand_title[
            has_brand_title["_title_prefix"].str.split().str.len() >= 2
        ]

        for (prefix, brand), group in has_brand_title.groupby(["_title_prefix", "brand"]):
            key = f"title:{prefix}||{brand}"
            if len(group) > 1:
                blocks[key] = group.reset_index(drop=False)

    return blocks
