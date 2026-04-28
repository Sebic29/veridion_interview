import ast
import pandas as pd


def check_sanity(original: pd.DataFrame, output: pd.DataFrame) -> dict:
    """Check that output size is within expected bounds."""
    input_rows = len(original)
    output_rows = len(output)
    removed = input_rows - output_rows
    removal_rate = removed / input_rows

    passed = output_rows <= input_rows and removal_rate <= 0.5

    return {
        "check": "Sanity",
        "passed": passed,
        "details": {
            "input_rows": input_rows,
            "output_rows": output_rows,
            "removed": removed,
            "removal_rate_pct": round(removal_rate * 100, 2),
        },
        "message": (
            "OK" if passed
            else f"FAIL — {'output larger than input' if output_rows > input_rows else f'{removal_rate*100:.1f}% of rows removed (threshold: 50%)'}"
        ),
    }


def check_null_degradation(original: pd.DataFrame, output: pd.DataFrame) -> dict:
    """Check that merging did not increase null counts in key columns."""
    key_columns = ["brand", "product_name", "product_title", "description"]
    violations = []

    for col in key_columns:
        if col not in original.columns or col not in output.columns:
            continue
        input_null_pct = original[col].isna().mean() * 100
        output_null_pct = output[col].isna().mean() * 100
        if output_null_pct > input_null_pct + 1:  # allow 1% tolerance
            violations.append({
                "column": col,
                "input_null_pct": round(input_null_pct, 2),
                "output_null_pct": round(output_null_pct, 2),
            })

    return {
        "check": "Null Degradation",
        "passed": len(violations) == 0,
        "details": violations,
        "message": "OK" if len(violations) == 0 else f"FAIL — {len(violations)} column(s) have more nulls after merging",
    }





def check_enrichment(merged_df: pd.DataFrame, original: pd.DataFrame) -> dict:
    """
    Check that merging actually enriched the data.
    For every merged cluster, the merged row should have equal or fewer null fields
    than the average of its source rows. If a merged row has MORE nulls than its
    sources, the merge logic lost data instead of gaining it.
    """
    key_columns = ["brand", "product_name", "product_title", "description"]
    degraded = []

    for _, row in merged_df.iterrows():
        indices = _parse_indices(row["source_row_indices"])
        if not indices:
            continue
        source_rows = original.loc[indices]

        # Average null count across source rows
        avg_source_nulls = source_rows[key_columns].isna().sum(axis=1).mean()
        # Null count in the merged row
        merged_nulls = sum(1 for col in key_columns if pd.isna(row.get(col)))

        if merged_nulls > avg_source_nulls:
            degraded.append({
                "cluster_size":      len(indices),
                "avg_source_nulls":  round(avg_source_nulls, 2),
                "merged_nulls":      merged_nulls,
                "product_name":      row.get("product_name", ""),
            })

    # Also compute overall enrichment stats
    total_source_nulls  = 0
    total_merged_nulls  = 0
    for _, row in merged_df.iterrows():
        indices = _parse_indices(row["source_row_indices"])
        if not indices:
            continue
        source_rows = original.loc[indices]
        total_source_nulls += source_rows[key_columns].isna().sum().sum()
        total_merged_nulls += sum(1 for col in key_columns if pd.isna(row.get(col)))

    fields_saved = total_source_nulls - (total_merged_nulls * len(key_columns))

    passed = len(degraded) == 0
    return {
        "check":   "Enrichment",
        "passed":  passed,
        "details": {
            "clusters_checked":        len(merged_df),
            "clusters_degraded":       len(degraded),
            "total_nulls_in_sources":  total_source_nulls,
            "total_nulls_after_merge": total_merged_nulls,
            "degraded_examples":       degraded[:5],
        },
        "message": (
            f"OK — merging reduced nulls across all {len(merged_df)} clusters "
            f"({total_source_nulls} source nulls → {total_merged_nulls} merged nulls)"
            if passed else
            f"FAIL — {len(degraded)} cluster(s) have more nulls after merging than their sources"
        ),
    }



def check_traceability(output: pd.DataFrame, original: pd.DataFrame) -> dict:
    """
    Check that every source_row_indices in the output points to a valid row
    in the input. If an index is missing or out of range, the output cannot
    be traced back to the source data — which means the pipeline has a bug.
    """
    valid_indices = set(original.index)
    broken = []

    for _, row in output.iterrows():
        indices = _parse_indices(row.get("source_row_indices", []))
        bad = [i for i in indices if i not in valid_indices]
        if bad:
            broken.append({
                "product_name":   row.get("product_name", ""),
                "invalid_indices": bad,
            })

    # Also check that every input row appears in exactly one output cluster
    all_claimed = []
    for _, row in output.iterrows():
        all_claimed.extend(_parse_indices(row.get("source_row_indices", [])))

    duplicated_claims = len(all_claimed) - len(set(all_claimed))
    missing_from_output = len(valid_indices) - len(set(all_claimed))

    passed = len(broken) == 0 and duplicated_claims == 0 and missing_from_output == 0

    return {
        "check":   "Traceability",
        "passed":  passed,
        "details": {
            "input_rows":              len(original),
            "output_rows":             len(output),
            "total_claimed_indices":   len(all_claimed),
            "invalid_index_rows":      len(broken),
            "duplicated_claims":       duplicated_claims,
            "missing_from_output":     missing_from_output,
        },
        "message": (
            f"OK — all {len(all_claimed):,} source indices are valid and every "
            f"input row appears in exactly one output record"
            if passed else
            f"FAIL — {len(broken)} invalid indices | "
            f"{duplicated_claims} rows claimed twice | "
            f"{missing_from_output} input rows not in output"
        ),
    }


def _parse_indices(value) -> list[int]:
    """Parse source_row_indices from string or list."""
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            return ast.literal_eval(value)
        except Exception:
            return []
    return []
