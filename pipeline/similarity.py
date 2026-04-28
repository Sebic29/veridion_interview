import os
import re
# Must be set before torch/ObjC libraries initialise — prevents SIGSEGV crash
# when Airflow forks a child process on Apple Silicon (macOS M-series chips).
os.environ.setdefault("OBJC_DISABLE_INITIALIZE_FORK_SAFETY", "YES")

import pandas as pd
import numpy as np
from sentence_transformers import SentenceTransformer
from sklearn.metrics.pairwise import cosine_similarity

_model = None


def encode_all(df: pd.DataFrame) -> np.ndarray:
    """
    Encode all products into AI vectors — called once before the block loop.

    Parameters
    ----------
    df : pd.DataFrame
        Full product dataframe after cleaning.

    Returns
    -------
    np.ndarray
        Array of shape (n_products, 384). Row i corresponds to row i in df.
    """
    import os
    os.environ.setdefault("OMP_NUM_THREADS", "1")
    os.environ.setdefault("MKL_NUM_THREADS", "1")
    os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")

    print("  Encoding all products with AI model (one time)...")
    texts = df.apply(build_canonical_text, axis=1).tolist()
    model = _get_model()
    embeddings = model.encode(texts, show_progress_bar=True, convert_to_numpy=True, batch_size=32)
    print(f"  Done — {len(embeddings):,} vectors computed")
    return embeddings


def build_canonical_text(row: pd.Series) -> str:
    """
    Combine all identity fields of a product into one text string for encoding.

    Text fields (name, title, brand) are included as-is. Array fields (color,
    materials, size, form) are formatted as "field=value1, value2". Description
    is truncated to 300 characters.

    Parameters
    ----------
    row : pd.Series
        A single product row from the dataframe.

    Returns
    -------
    str
        All available fields joined by " || ".
        Example: "Schecter C-1 Classic || schecter || color=Black"
    """
    parts = []

    for field in ["product_name", "product_title", "brand"]:
        val = row.get(field)
        if val and isinstance(val, str) and val.strip():
            parts.append(val.strip())

    for field in ["color", "materials", "size", "form"]:
        val = row.get(field)
        if val is not None and hasattr(val, "__iter__") and not isinstance(val, str):
            items = [str(v) for v in val if v]
            if items:
                parts.append(f"{field}={', '.join(items)}")

    desc = row.get("description")
    if desc and isinstance(desc, str) and desc.strip():
        parts.append(desc.strip()[:300])

    return " || ".join(parts)


def same_domain_title_pairs(df: pd.DataFrame) -> list[tuple[int, int]]:
    """
    Find duplicate pairs where the same product_title appears more than once
    on the same root_domain (re-scrape duplicates not caught by SKU matching).

    Parameters
    ----------
    df : pd.DataFrame
        Full product dataframe. Expected columns: index, root_domain, product_title.

    Returns
    -------
    list of (int, int)
        Pairs of row indices sharing the same domain and title.
    """
    pairs = []
    has_title = df[df["product_title"].notna() & df["root_domain"].notna()].copy()
    has_title["_title_norm"] = has_title["product_title"].str.lower().str.strip()
    has_title["_domain_norm"] = has_title["root_domain"].str.lower().str.strip()

    for _, group in has_title.groupby(["_domain_norm", "_title_norm"]):
        idxs = list(group["index"])
        if len(idxs) < 2:
            continue
        for i in range(len(idxs)):
            for j in range(i + 1, len(idxs)):
                pairs.append((idxs[i], idxs[j]))
    return pairs


def _get_model() -> SentenceTransformer:
    """Load the sentence transformer model once and reuse it (singleton)."""
    global _model
    if _model is None:
        _model = SentenceTransformer("all-MiniLM-L6-v2")
    return _model


def exact_match_pairs(df: pd.DataFrame) -> list[tuple[int, int]]:
    """
    Find duplicate pairs by exact SKU match. Works same-domain and cross-domain.

    Parameters
    ----------
    df : pd.DataFrame
        Products in one block. Expected columns: product_identifier, index.

    Returns
    -------
    list of (int, int)
        Pairs of row indices that share the same SKU.
    """
    pairs = set()

    _prefix_re = re.compile(r"^\s*[\w/]+\s*:\s*", re.IGNORECASE)

    def _normalize_id(raw: str) -> str:
        return _prefix_re.sub("", raw).strip().upper()

    def _ids_for_row(val) -> list[str]:
        if not hasattr(val, "__iter__") or isinstance(val, str):
            return []
        return [_normalize_id(str(v)) for v in val if v and str(v).strip()]

    # Same-domain: primary SKU only — two rows on the same site sharing their
    # first/main SKU are a true scraping duplicate. Using the full set would
    # falsely chain product-family pages that list overlapping variant SKUs.
    # Cross-domain: full set — different sites may use any variant of a SKU.
    primary_groups: dict[str, list[tuple[int, str]]] = {}
    full_groups: dict[str, list[tuple[int, str]]] = {}

    for _, row in df.iterrows():
        ids = _ids_for_row(row.get("product_identifier"))
        domain = str(row.get("root_domain", ""))
        idx = row["index"]
        if ids:
            primary_groups.setdefault(ids[0], []).append((idx, domain))
        for nid in ids:
            full_groups.setdefault(nid, []).append((idx, domain))

    # Same-domain pairs via primary SKU
    for entries in primary_groups.values():
        by_domain: dict[str, list[int]] = {}
        for idx, d in entries:
            by_domain.setdefault(d, []).append(idx)
        for idxs in by_domain.values():
            for i in range(len(idxs)):
                for j in range(i + 1, len(idxs)):
                    pairs.add((idxs[i], idxs[j]))

    # Cross-domain pairs via full SKU set
    for entries in full_groups.values():
        cross = [(idx, d) for idx, d in entries]
        for i in range(len(cross)):
            for j in range(i + 1, len(cross)):
                idx_i, d_i = cross[i]
                idx_j, d_j = cross[j]
                if d_i != d_j:
                    pairs.add((idx_i, idx_j))

    return list(pairs)


def embedding_candidate_pairs(
    block_df: pd.DataFrame,
    all_embeddings: np.ndarray,
    threshold: float = 0.87,
) -> list[tuple[int, int]]:
    """
    Find duplicate pairs by cosine similarity on pre-computed embeddings.

    Same-domain pairs are always skipped — products on the same website look
    similar by design, which is not duplication.

    Parameters
    ----------
    block_df : pd.DataFrame
        Products in one block. Expected columns: index, root_domain.

    all_embeddings : np.ndarray
        Full embedding array (n_products, 384) from encode_all().

    threshold : float, optional
        Minimum cosine similarity to consider a pair a duplicate. Default 0.87.

    Returns
    -------
    list of (int, int)
        Cross-domain pairs whose cosine similarity is >= threshold.
    """
    pairs = []

    indices = block_df["index"].tolist()

    if len(indices) < 2:
        return pairs

    # Slice the pre-computed vectors for this block
    block_embeddings = all_embeddings[indices]

    sim_matrix = cosine_similarity(block_embeddings)
    np.fill_diagonal(sim_matrix, 0)

    # Never create embedding pairs from the same domain.
    # Same-domain duplicates are handled by exact_match_pairs (identical SKU).
    # Embedding similarity alone is not reliable enough within a single site's catalog.
    domains = block_df.set_index("index")["root_domain"].to_dict()

    rows, cols = np.where(sim_matrix >= threshold)
    for r, c in zip(rows, cols):
        if r < c:
            i, j = indices[r], indices[c]
            if domains.get(i) == domains.get(j):
                continue
            pairs.append((i, j))

    return pairs
