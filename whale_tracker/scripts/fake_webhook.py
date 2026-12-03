#!/usr/bin/env python3
"""
Send a fake signed webhook to test the webhook receiver.

Usage:
    python scripts/fake_webhook.py http://localhost:8000 ethereum valid
    python scripts/fake_webhook.py http://localhost:8000 ethereum invalid
"""
import sys
import json
import hmac
import hashlib
import httpx
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
from whale_tracker.core import config  # noqa: E402  (loads .env)


def create_fake_alchemy_payload():
    """Create a realistic Alchemy ADDRESS_ACTIVITY payload"""
    return {
        "webhookId": "wh_test123",
        "id": "whevt_test456",
        "createdAt": "2024-10-04T12:00:00Z",
        "type": "ADDRESS_ACTIVITY",
        "event": {
            "network": "ETH_MAINNET",
            "activity": [
                {
                    "fromAddress": "0x1234567890abcdef1234567890abcdef12345678",
                    "toAddress": "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd",
                    "hash": "0xaaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffffgggg",
                    "blockNum": "0x12345678",
                    "category": "token",
                    "asset": "USDC",
                    "value": 1000000,
                    "rawContract": {
                        "address": "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
                        "decimals": 6,
                        "rawValue": "0x000000000000000000000000000000000000000000000000000000003b9aca00"
                    },
                    "log": {
                        "logIndex": "0x5",
                        "transactionHash": "0xaaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffffgggg"
                    }
                }
            ]
        }
    }


def compute_signature(body: bytes, signing_key: str) -> str:
    """Compute HMAC-SHA256 signature"""
    return hmac.new(
        signing_key.encode(),
        body,
        hashlib.sha256
    ).hexdigest()


async def send_webhook(base_url: str, chain: str, signing_key: str, valid_sig: bool = True):
    """Send a fake webhook to the server"""
    payload = create_fake_alchemy_payload()
    body = json.dumps(payload).encode()

    if valid_sig:
        signature = compute_signature(body, signing_key)
        print(f"✓ Using valid signature: {signature[:20]}...")
    else:
        signature = "0xinvalidhash"
        print(f"✗ Using INVALID signature: {signature}")

    url = f"{base_url}/webhook/{chain}"
    headers = {
        "X-Alchemy-Signature": signature,
        "Content-Type": "application/json"
    }

    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(url, content=body, headers=headers)
            print(f"Response: {response.status_code}")
            print(f"Body: {response.text}")
            return response.status_code
        except Exception as e:
            print(f"Error: {e}")
            return None


async def main():
    if len(sys.argv) < 4:
        print("Usage: python scripts/fake_webhook.py <base_url> <chain> <valid|invalid>")
        print("Example: python scripts/fake_webhook.py http://localhost:8000 ethereum valid")
        sys.exit(1)

    base_url = sys.argv[1]
    chain = sys.argv[2]
    sig_type = sys.argv[3]

    # Use the real signing key from .env (WEBHOOKS_JSON) so the running server accepts it;
    # fall back to the .env.example test key.
    signing_key = config.WEBHOOKS.get(chain, {}).get("signing_key") or "whsk_test_secret_123"
    valid_sig = sig_type.lower() == "valid"

    print(f"Sending webhook to {base_url}/webhook/{chain}")
    print(f"Signature: {sig_type}")

    status = await send_webhook(base_url, chain, signing_key, valid_sig)

    if status == 200 and valid_sig:
        print("✅ Success: Webhook accepted")
        sys.exit(0)
    elif status == 401 and not valid_sig:
        print("✅ Success: Invalid webhook rejected")
        sys.exit(0)
    else:
        print(f"❌ Unexpected response: {status}")
        sys.exit(1)


if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
