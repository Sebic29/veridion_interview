import pandas as pd
import numpy as np


def merge_cluster(rows: pd.DataFrame) -> dict:
    """
    Merge a cluster of duplicate rows into one enriched record.

    Parameters
    ----------
    rows : pd.DataFrame
        All source rows belonging to one duplicate cluster.

    Returns
    -------
    dict
        A single merged record with the best available value for each field.
    """
    merged = {}

    string_cols = ["product_name", "product_title", "product_summary", "brand", "description", "unspsc", "root_domain", "page_url"]
    array_cols = ["intended_industries", "applicability", "materials", "color", "size",
                  "price", "ingredients", "manufacturing_countries", "manufacturing_type",
                  "customization", "packaging_type", "form", "purity", "energy_efficiency",
                  "pressure_rating", "power_rating", "quality_standards_and_certifications",
                  "miscellaneous_features", "ethical_and_sustainability_practices",
                  "production_capacity", "eco_friendly", "product_identifier"]

    for col in string_cols:
        if col in rows.columns:
            merged[col] = _longest(rows[col].tolist())

    for col in array_cols:
        if col in rows.columns:
            merged[col] = _union_array(rows[col].tolist())

    # Keep manufacturing_year if valid
    years = [y for y in rows["manufacturing_year"].tolist() if y != -1]
    merged["manufacturing_year"] = years[0] if years else -1

    return merged


def _longest(values: list) -> str | None:
    """
    Return the longest non-null string from a list.

    Parameters
    ----------
    values : list
        String values from all rows in a cluster (may include None).

    Returns
    -------
    str or None
        The longest non-empty string, or None if all values are null.
    """
    candidates = [v for v in values if v and isinstance(v, str) and v.strip()]
    return max(candidates, key=len) if candidates else None


def _union_array(values: list) -> list:
    """
    Merge array fields by taking the union of all values across all rows.

    Parameters
    ----------
    values : list
        Arrays from all rows in a cluster (may include None or empty lists).

    Returns
    -------
    list
        Deduplicated union of all items, as strings.
    """
    result = set()
    for v in values:
        if v is None:
            continue
        if hasattr(v, "__iter__") and not isinstance(v, str):
            for item in v:
                if item is not None:
                    result.add(str(item))
    return list(result)
