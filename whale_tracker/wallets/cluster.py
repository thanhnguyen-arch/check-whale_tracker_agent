"""Group wallets that likely belong to one entity (shared funding source / counterparties)"""
from collections import defaultdict
from typing import Dict, List, Set


def cluster_wallets(funders: Dict[str, str], min_size: int = 2) -> List[Set[str]]:
    """funders: wallet -> address that first funded it. Wallets sharing a funder form a cluster."""
    groups: Dict[str, Set[str]] = defaultdict(set)
    for wallet, funder in funders.items():
        if funder:
            groups[funder.lower()].add(wallet.lower())
    return [g for g in groups.values() if len(g) >= min_size]
