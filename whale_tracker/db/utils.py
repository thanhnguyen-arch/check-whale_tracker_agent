"""Small helpers shared by the db package: time handling, payload and row conversion."""
from datetime import datetime, timezone
from typing import Any, Dict, Optional


def utcnow() -> datetime:
    """Timezone-aware UTC now (the naive-UTC helper in datetime is deprecated)."""
    return datetime.now(timezone.utc)


def as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize to aware UTC. Naive values (e.g. from test payloads) are taken to already be UTC."""
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def extract_tx_hash(payload: dict) -> Optional[str]:
    """First activity's tx hash (lowercased) from an Alchemy ADDRESS_ACTIVITY payload, or None."""
    try:
        for activity in payload.get("event", {}).get("activity", []):
            if activity.get("hash"):
                return activity["hash"].lower()
    except AttributeError:
        pass
    return None


def row_to_dict(obj) -> Dict[str, Any]:
    """An ORM row as a plain dict of its column values."""
    return {c.name: getattr(obj, c.key) for c in obj.__table__.columns}
