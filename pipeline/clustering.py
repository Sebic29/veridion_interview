import networkx as nx


def build_clusters(pairs: list[tuple[int, int]], all_indices: list[int]) -> list[set[int]]:
    """
    Group duplicate pairs into clusters using connected components.

    Parameters
    ----------
    pairs : list of (int, int)
        Duplicate pairs from exact_match_pairs() and embedding_candidate_pairs().

    all_indices : list of int
        All original row indices. Products with no pairs become singleton clusters.

    Returns
    -------
    list of set[int]
        One set per cluster containing the original row indices of all members.
    """
    G = nx.Graph()
    G.add_nodes_from(all_indices)
    G.add_edges_from(pairs)
    return list(nx.connected_components(G))
