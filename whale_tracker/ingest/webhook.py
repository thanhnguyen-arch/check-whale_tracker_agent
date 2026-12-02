"""Alchemy webhook receiver endpoints.

    POST /webhook/alchemy    one URL for every chain: the chain is whichever configured webhook's signing key
                             verifies the signature
    POST /webhook/{chain}    a dedicated URL per chain (same checks)

Signatures are HMAC-SHA256 of the raw body, keyed with the *webhook's own signing key* (WEBHOOKS_JSON), sent in
`X-Alchemy-Signature`. The Alchemy "Auth Token" is a different credential (it authorises the Notify API that adds
and removes addresses) and can NOT verify deliveries.

Only ADDRESS_ACTIVITY webhooks are understood by the pipeline (payload `event.activity`). A delivery of another
type (e.g. a GraphQL "custom" webhook) is still stored but logged and counted as `unexpected_shape`, because it
would otherwise be processed into nothing without any visible error.
"""
import json
import logging
from typing import Optional

from fastapi import APIRouter, Depends, Request, HTTPException
from starlette.responses import JSONResponse

import config
from database import Database
from ingest.signature import verify_alchemy_signature
from observability.metrics import WEBHOOKS

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/webhook", tags=["webhook"])


def get_db(request: Request) -> Database:
    """The single shared Database, created in main.py's lifespan."""
    return request.app.state.db


def chain_for_signature(body: bytes, signature: Optional[str]) -> Optional[str]:
    """The configured chain whose signing key produced this signature, or None. Every key is checked, so the time
    taken does not reveal which chain (or how many) matched."""
    matched = None
    for chain, hook in config.WEBHOOKS.items():
        if verify_alchemy_signature(body, signature, hook.get("signing_key")) and matched is None:
            matched = chain
    return matched


def _is_address_activity(payload) -> bool:
    event = payload.get("event") if isinstance(payload, dict) else None
    return isinstance(event, dict) and isinstance(event.get("activity"), list)


async def _store(chain: str, body: bytes, db: Database) -> JSONResponse:
    """Parse a VERIFIED delivery and put it on the durable queue. Returns 200 at once; a worker does the rest."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in webhook: {e}")
        WEBHOOKS.labels(chain=chain, result="bad_json").inc()
        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not _is_address_activity(payload):
        WEBHOOKS.labels(chain=chain, result="unexpected_shape").inc()
        logger.warning(f"Webhook from {chain} is not an ADDRESS_ACTIVITY payload (no event.activity list): it will "
                       f"not produce any trades. Create the Alchemy webhook as 'Address Activity', not 'Custom/GraphQL'.")

    tx_hash = None  # for the log line only
    if _is_address_activity(payload):
        activities = payload["event"]["activity"]
        if activities and isinstance(activities[0], dict):
            tx_hash = activities[0].get("hash")

    try:
        event_id = await db.save_raw_event(chain, payload)
        if event_id:
            logger.info(f"Stored webhook event {event_id} from {chain} (tx: {tx_hash})")
        else:
            logger.info(f"Webhook event already processed (duplicate tx: {tx_hash})")
    except Exception as e:
        logger.error(f"Error storing webhook event: {e}")
        WEBHOOKS.labels(chain=chain, result="storage_error").inc()
        raise HTTPException(status_code=500, detail="Failed to store event")

    WEBHOOKS.labels(chain=chain, result="accepted").inc()
    return JSONResponse({"status": "received"}, status_code=200)


# Declared BEFORE /{chain}: otherwise "alchemy" would be read as a chain name
@router.post("/alchemy")
async def receive_any_chain(request: Request, db: Database = Depends(get_db)):
    """One endpoint for all chains; the verifying signing key tells us which chain this delivery is for."""
    body = await request.body()
    chain = chain_for_signature(body, request.headers.get("X-Alchemy-Signature"))
    if chain is None:
        logger.warning("Webhook on /webhook/alchemy matched no configured signing key")
        WEBHOOKS.labels(chain="unknown", result="bad_signature").inc()  # never label by raw request input
        raise HTTPException(status_code=401, detail="Signature verification failed")
    return await _store(chain, body, db)


@router.post("/{chain}")
async def receive_webhook(chain: str, request: Request, db: Database = Depends(get_db)):
    """Receive and store an Alchemy ADDRESS_ACTIVITY webhook for one named chain."""
    if chain not in config.WEBHOOKS:
        WEBHOOKS.labels(chain="unknown", result="unknown_chain").inc()  # never label by raw request input
        raise HTTPException(status_code=404, detail=f"Chain {chain} not configured")

    body = await request.body()
    signature = request.headers.get("X-Alchemy-Signature")
    if not verify_alchemy_signature(body, signature, config.WEBHOOKS[chain].get("signing_key")):
        logger.warning(f"Invalid signature from {chain} webhook")
        WEBHOOKS.labels(chain=chain, result="bad_signature").inc()
        raise HTTPException(status_code=401, detail="Signature verification failed")
    return await _store(chain, body, db)
