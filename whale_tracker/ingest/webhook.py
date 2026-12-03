"""Alchemy webhook receiver endpoints.

    POST /webhook/alchemy    one URL for every chain: the chain is whichever configured webhook's signing key
                             verifies the signature
    POST /webhook/{chain}    a dedicated URL per chain (same checks)

Signatures are HMAC-SHA256 of the raw body, keyed with the *webhook's own signing key* (WEBHOOKS_JSON /
ALCHEMY_SIGNING_KEY), sent in `X-Alchemy-Signature`. The Alchemy "Auth Token" is a different credential
(it authorises the Notify API that adds and removes addresses) and can NOT verify deliveries.

Only ADDRESS_ACTIVITY webhooks are understood by the pipeline (payload `event.activity`). A delivery of another
type (e.g. a GraphQL "custom" webhook) is still stored but logged and counted as `unexpected_shape`, because it
would otherwise be processed into nothing without any visible error.
"""
import json
import logging
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from starlette.responses import JSONResponse

from whale_tracker.core import chains, config
from whale_tracker.db import Database
from whale_tracker.ingest.signature import verify_alchemy_signature
from whale_tracker.models import VerifiedWebhook
from whale_tracker.observability.metrics import WEBHOOKS

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/webhook", tags=["webhook"])


def get_db(request: Request) -> Database:
    """The single shared Database, created in main.py's lifespan."""
    return request.app.state.db


def _signing_key_for_chain(chain: str) -> Optional[str]:
    """Return the configured Alchemy webhook signing key for `chain`, falling back to ALCHEMY_SIGNING_KEY."""
    hook = config.WEBHOOKS.get(chain)
    if isinstance(hook, dict) and hook.get("signing_key"):
        return hook["signing_key"]
    return getattr(config, "ALCHEMY_SIGNING_KEY", "") or None


def chain_for_signature(body: bytes, signature: Optional[str]) -> Optional[str]:
    """The configured chain whose signing key produced this signature, or None. Every key is checked, so the time
    taken does not reveal which chain (or how many) matched."""
    matched: Optional[str] = None
    for chain, hook in config.WEBHOOKS.items():
        key = (hook.get("signing_key") if isinstance(hook, dict) else None) or getattr(config, "ALCHEMY_SIGNING_KEY", "")
        if verify_alchemy_signature(body, signature, key) and matched is None:
            matched = chain
    if matched is None and not config.WEBHOOKS:
        fallback_key = getattr(config, "ALCHEMY_SIGNING_KEY", "")
        if fallback_key and verify_alchemy_signature(body, signature, fallback_key):
            matched = "ethereum"
    return matched


async def verify_webhook_signature(
    request: Request,
    x_alchemy_signature: Optional[str] = Header(default=None, alias="X-Alchemy-Signature"),
) -> VerifiedWebhook:
    """FastAPI dependency: verify `X-Alchemy-Signature` (HMAC-SHA256) against raw request body.

    Raises HTTPException(401) when missing or invalid, without leaking stack traces or secret state.
    """
    chain_param = request.path_params.get("chain")
    if chain_param is not None:
        fallback_key = getattr(config, "ALCHEMY_SIGNING_KEY", "")
        chain_configured = chain_param in config.WEBHOOKS or (
            not config.WEBHOOKS and bool(fallback_key) and chains.get_chain(chain_param) is not None
        )
        if not chain_configured:
            WEBHOOKS.labels(chain="unknown", result="unknown_chain").inc()  # never label by raw request input
            raise HTTPException(status_code=404, detail="Chain not configured")

        try:
            body = await request.body()
        except Exception as exc:
            logger.error("Failed reading webhook body: %s", type(exc).__name__)
            raise HTTPException(status_code=500, detail="Failed to read request") from None

        if not verify_alchemy_signature(body, x_alchemy_signature, _signing_key_for_chain(chain_param)):
            logger.warning("Invalid signature from %s webhook", chain_param)
            WEBHOOKS.labels(chain=chain_param, result="bad_signature").inc()
            raise HTTPException(status_code=401, detail="Signature verification failed")
        return VerifiedWebhook(chain=chain_param, body=body)

    try:
        body = await request.body()
    except Exception as exc:
        logger.error("Failed reading webhook body: %s", type(exc).__name__)
        raise HTTPException(status_code=500, detail="Failed to read request") from None

    matched_chain = chain_for_signature(body, x_alchemy_signature)
    if matched_chain is None:
        logger.warning("Webhook on /webhook/alchemy matched no configured signing key")
        WEBHOOKS.labels(chain="unknown", result="bad_signature").inc()  # never label by raw request input
        raise HTTPException(status_code=401, detail="Signature verification failed")
    return VerifiedWebhook(chain=matched_chain, body=body)


def _is_address_activity(payload) -> bool:
    event = payload.get("event") if isinstance(payload, dict) else None
    return isinstance(event, dict) and isinstance(event.get("activity"), list)


async def _store(chain: str, body: bytes, db: Database) -> JSONResponse:
    """Parse a VERIFIED delivery and put it on the durable queue. Returns 200 at once; a worker does the rest."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        logger.error("Invalid JSON in webhook payload for %s", chain)
        WEBHOOKS.labels(chain=chain, result="bad_json").inc()
        raise HTTPException(status_code=400, detail="Invalid JSON") from None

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
    except Exception as exc:
        logger.error("Error storing webhook event (%s)", type(exc).__name__)
        WEBHOOKS.labels(chain=chain, result="storage_error").inc()
        raise HTTPException(status_code=500, detail="Failed to store event") from None

    WEBHOOKS.labels(chain=chain, result="accepted").inc()
    return JSONResponse({"status": "received"}, status_code=200)


# Declared BEFORE /{chain}: otherwise "alchemy" would be read as a chain name
@router.post("/alchemy")
async def receive_any_chain(
    verified: VerifiedWebhook = Depends(verify_webhook_signature),
    db: Database = Depends(get_db),
):
    """One endpoint for all chains; the verifying signing key tells us which chain this delivery is for."""
    return await _store(verified.chain, verified.body, db)


@router.post("/{chain}")
async def receive_webhook(
    chain: str,
    verified: VerifiedWebhook = Depends(verify_webhook_signature),
    db: Database = Depends(get_db),
):
    """Receive and store an Alchemy ADDRESS_ACTIVITY webhook for one named chain."""
    return await _store(verified.chain, verified.body, db)
