"""Keep the Alchemy webhook address list in sync with the active watchlist"""
import logging
from typing import List

import httpx

from whale_tracker.core import config

logger = logging.getLogger(__name__)

# Verified against Alchemy docs: PATCH, X-Alchemy-Token header, 200 + {} on success, 400 if malformed.
UPDATE_URL = "https://dashboard.alchemy.com/api/update-webhook-addresses"


async def sync_webhook_addresses(chain: str, add: List[str], remove: List[str]) -> bool:
    webhook = config.WEBHOOKS.get(chain)
    if not webhook:
        logger.error(f"No webhook configured for {chain}")
        return False
    if not add and not remove:
        return True

    body = {
        "webhook_id": webhook["id"],
        "addresses_to_add": [a.lower() for a in add],
        "addresses_to_remove": [a.lower() for a in remove],
    }
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.patch(UPDATE_URL, json=body, headers={"X-Alchemy-Token": config.ALCHEMY_AUTH_TOKEN})
    except httpx.HTTPError as e:  # timeout / connection reset: report "not synced" instead of crashing the caller
        logger.error(f"Webhook sync for {chain} failed: {type(e).__name__}: {e}")
        return False
    if r.status_code != 200:
        hint = " (the webhook must be of type Address Activity)" if r.status_code == 400 else ""
        logger.error(f"Webhook sync failed {r.status_code}{hint}: {r.text[:200]}")
        return False
    return True
