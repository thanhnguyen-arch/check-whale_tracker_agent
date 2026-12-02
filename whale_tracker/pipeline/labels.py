"""Address label lookup (exchange, router, bridge)"""
import json
import logging
from pathlib import Path
from typing import Dict, Optional

logger = logging.getLogger(__name__)

SEED_PATH = Path(__file__).resolve().parent.parent / "data" / "labels_seed.json"


def get_label_type(address: str, labels: Dict[str, str]) -> Optional[str]:
    """
    Lookup address label type (exchange, router, bridge, etc).

    Args:
        address: Address to lookup (lowercased)
        labels: Dict of address -> label_type

    Returns:
        Label type or None
    """
    address = address.lower()
    return labels.get(address)


def _read_seed(path: Path):
    try:
        raw = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as e:
        logger.warning(f"Could not load labels seed {path}: {e}")
        return {}
    for addr, entry in raw.items():
        if isinstance(entry, str):  # legacy: "address": "router"
            yield addr.lower(), entry, None
        else:  # {"type": "router", "name": "1inch Router"}
            yield addr.lower(), entry["type"], entry.get("name")


def load_labels(path: Path = SEED_PATH) -> Dict[str, str]:
    """address (lowercased) -> label TYPE (router/exchange/bridge). The classifier relies on the type."""
    return {addr: label_type for addr, label_type, _ in _read_seed(path)}


def load_label_names(path: Path = SEED_PATH) -> Dict[str, str]:
    """address (lowercased) -> human-readable name, for entries that have one."""
    return {addr: name for addr, _, name in _read_seed(path) if name}
