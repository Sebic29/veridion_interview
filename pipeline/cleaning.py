import re
import pandas as pd


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """
    Run all cleaning steps before the pipeline starts.

    Parameters
    ----------
    df : pd.DataFrame
        Raw input dataframe loaded from the parquet file.

    Returns
    -------
    pd.DataFrame
        Same dataframe with null product_name and brand fields filled where possible.
        Row count is unchanged — cleaning never drops rows.
    """
    print("[Cleaning]")
    df = fill_product_name_from_title(df)
    df = extract_brand_from_title(df)
    return df


def fill_product_name_from_title(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fill null product_name by copying from product_title.

    Parameters
    ----------
    df : pd.DataFrame
        Expected columns: product_name, product_title.

    Returns
    -------
    pd.DataFrame
        Copy of df with null product_name values filled from product_title.
    """
    df = df.copy()
    missing_name = df["product_name"].isna()
    df.loc[missing_name, "product_name"] = df.loc[missing_name, "product_title"]
    filled = missing_name.sum()
    print(f"  product_name: filled {filled} nulls from product_title")
    return df


def extract_brand_from_title(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fill null brand values by searching for known brand names in other text columns.

    Runs three passes in order: product_title → description → product_summary.
    Only brands with 4+ characters are used. Brands are checked longest-first
    so multi-word brands match before their individual words.

    Parameters
    ----------
    df : pd.DataFrame
        Expected columns: brand, product_title, description, product_summary.

    Returns
    -------
    pd.DataFrame
        Copy of df with null brand values filled wherever a known brand was found.
        Rows with no match remain null.
    """
    df = df.copy()

    known_brands = sorted(
        (b for b in df["brand"].dropna().str.strip().str.lower().unique() if len(b) >= 4),
        key=len,
        reverse=True  
    )

    original_null = df["brand"].isna().sum()
    missing_brand = df["brand"].isna()

    # Pass 1 — search in product_title
    titles = df.loc[missing_brand, "product_title"].str.lower().str.strip().fillna("")
    df = _search_brands_in_text(df, known_brands, titles, missing_brand)
    after_title = df["brand"].isna().sum()
    filled_from_title = original_null - after_title

    # Pass 2 — for rows still missing a brand, search in description
    still_missing_brand = df["brand"].isna()
    descriptions = df.loc[still_missing_brand, "description"].str.lower().str.strip().fillna("")
    df = _search_brands_in_text(df, known_brands, descriptions, still_missing_brand)
    after_desc = df["brand"].isna().sum()
    filled_from_desc = after_title - after_desc

    # Pass 3 — for rows still missing a brand, search in product_summary
    still_missing_brand = df["brand"].isna()
    summaries = df.loc[still_missing_brand, "product_summary"].str.lower().str.strip().fillna("")
    df = _search_brands_in_text(df, known_brands, summaries, still_missing_brand)
    filled_from_summary = after_desc - df["brand"].isna().sum()

    print(f"  Brand: {original_null:,} nulls → filled {filled_from_title:,} from title + {filled_from_desc:,} from description + {filled_from_summary:,} from summary → {df['brand'].isna().sum():,} remaining null")

    return df


def _search_brands_in_text(
    df: pd.DataFrame,
    known_brands: list,
    text_series: pd.Series,
    missing_brand: pd.Series,
) -> pd.DataFrame:
    """
    Search a text column for known brand names and fill the brand column where found.

    Parameters
    ----------
    df : pd.DataFrame
        Full dataframe being cleaned. brand column is updated for matched rows.

    known_brands : list of str
        Known brand names, lowercased and sorted longest-first.

    text_series : pd.Series
        Lowercased text column to search in (title, description, or summary).

    missing_brand : pd.Series of bool
        Boolean mask of rows that had a null brand at the start of this pass.

    Returns
    -------
    pd.DataFrame
        Same df with brand filled for every row where a match was found.
    """
    for brand in known_brands:
        still_missing = df["brand"].isna() & missing_brand
        if not still_missing.any():
            break
        pattern = r'\b' + re.escape(brand) + r'\b'
        candidates = text_series[still_missing[missing_brand]]
        matches = candidates.str.contains(pattern, regex=True, na=False)
        matched_indices = candidates[matches].index
        df.loc[matched_indices, "brand"] = brand
    return df
