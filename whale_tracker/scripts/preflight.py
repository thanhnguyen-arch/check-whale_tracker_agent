"""Read-only go-live check: run it on the machine that will run the bot, BEFORE `docker compose up`.

    venv/bin/python scripts/preflight.py            # inside the project folder
    docker compose run --rm --no-deps bot_backend python scripts/preflight.py

It reads .env and talks to Telegram, Alchemy, Etherscan and the database with read-only calls (nothing is sent,
created or changed). Secrets are never printed. Exit code 0 = no blocking problem, 1 = fix the FAIL lines first.
"""
import asyncio
import sys
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import httpx  # noqa: E402

from whale_tracker.core import config  # noqa: E402

OK, WARN, FAIL = "OK  ", "WARN", "FAIL"
results = []


def report(level: str, text: str) -> None:
    results.append(level)
    print(f"[{level}] {text}")


def check_config() -> None:
    errors = config.collect_config_errors()
    for e in errors:
        report(FAIL, f"config: {e}")
    if not errors:
        report(OK, f"config: complete, chains enabled = {', '.join(config.WEBHOOKS)}")
    if config.METRICS_ENABLED and not config.METRICS_TOKEN:
        report(WARN, "config: METRICS_TOKEN is empty, /metrics is open to anyone who can reach port 8000")


async def check_telegram(client: httpx.AsyncClient) -> None:
    try:
        r = await client.get(f"https://api.telegram.org/bot{config.TELEGRAM_TOKEN}/getMe")
        body = r.json()
    except Exception as e:  # the exception text can contain the URL (= the token): print the type only
        report(FAIL, f"telegram: unreachable ({type(e).__name__})")
        return
    if body.get("ok"):
        report(OK, f"telegram: token valid (@{body['result'].get('username')})")
    else:
        report(FAIL, f"telegram: token rejected ({body.get('description')})")


async def check_alchemy(client: httpx.AsyncClient) -> None:
    for chain in config.WEBHOOKS:
        try:
            r = await client.post(config.alchemy_url(chain), json={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
            ok = r.status_code == 200 and "result" in r.json()
        except Exception as e:
            ok = False
            print(f"       ({type(e).__name__})")
        report(OK if ok else FAIL, f"alchemy rpc {chain}: {'reachable, key valid' if ok else 'failed, check ALCHEMY_API_KEY and that the app has this network enabled'}")

    try:
        r = await client.get("https://dashboard.alchemy.com/api/team-webhooks", headers={"X-Alchemy-Token": config.ALCHEMY_AUTH_TOKEN})
    except Exception as e:
        report(FAIL, f"alchemy webhooks: unreachable ({type(e).__name__})")
        return
    if r.status_code != 200:
        report(FAIL, f"alchemy webhooks: HTTP {r.status_code}, check ALCHEMY_AUTH_TOKEN")
        return
    remote = {h.get("id"): h for h in r.json().get("data", [])}
    for chain, hook in config.WEBHOOKS.items():
        h = remote.get(hook.get("id"))
        if h is None:
            report(FAIL, f"webhook {chain}: id from WEBHOOKS_JSON does not exist in this Alchemy team")
            continue
        if h.get("webhook_type") != "ADDRESS_ACTIVITY":
            report(FAIL, f"webhook {chain}: type is {h.get('webhook_type')}, must be ADDRESS_ACTIVITY (Create webhook > Address Activity). "
                         f"Other types deliver a different payload that the bot cannot read and /add cannot register addresses on them")
        if not h.get("is_active"):
            report(FAIL, f"webhook {chain}: is NOT active (paused, or Alchemy could not reach the URL), no delivery will arrive")
        if h.get("signing_key") != hook.get("signing_key"):
            report(FAIL, f"webhook {chain}: signing_key in WEBHOOKS_JSON differs from Alchemy, every delivery would get 401")
        url = urlparse(h.get("webhook_url", ""))
        if h.get("webhook_type") == "ADDRESS_ACTIVITY" and h.get("is_active") and h.get("signing_key") == hook.get("signing_key"):
            report(OK, f"webhook {chain}: ADDRESS_ACTIVITY, active, key matches -> {url.scheme}://{url.hostname}{url.path}")
        if url.scheme != "https" or url.path not in (f"/webhook/{chain}", "/webhook/alchemy"):
            report(WARN, f"webhook {chain}: URL path is {url.path!r}, expected /webhook/alchemy or /webhook/{chain}")
        if "ngrok" in (url.hostname or ""):
            report(WARN, f"webhook {chain}: URL is an ngrok tunnel; on a VPS point it at your domain (https://<domain>/webhook/alchemy)")


async def check_etherscan(client: httpx.AsyncClient) -> None:
    if not config.ETHERSCAN_API_KEY:
        report(WARN, "etherscan: no ETHERSCAN_API_KEY, /add cannot load wallet history")
        return
    for chain in config.WEBHOOKS:
        spec = config.chains.get_chain(chain)
        if spec is None:
            continue
        try:
            r = await client.get(config.EXPLORER_API_URL, params={"chainid": spec.chain_id, "module": "proxy", "action": "eth_blockNumber", "apikey": config.ETHERSCAN_API_KEY})
            ok = "result" in r.json() and r.json().get("status") != "0"
        except Exception as e:
            ok = False
            print(f"       ({type(e).__name__})")
        report(OK if ok else WARN, f"etherscan {chain}: {'works' if ok else 'not usable on this plan/key, /add will refuse this chain'}")


async def check_database() -> None:
    """Connects and runs SELECTs only. It does NOT create tables: the bot does that itself on first start."""
    from whale_tracker.db import Database
    db = Database(config.DATABASE_URL or config.DATABASE_PATH)
    try:
        await db.fetch_all("SELECT 1 AS ok")
    except Exception as e:
        report(FAIL, f"database: cannot connect ({type(e).__name__}), check DATABASE_URL (password percent-encoded? pooler region?)")
        await db.dispose()
        return
    try:
        version = (await db.fetch_all("SELECT MAX(version) AS v FROM schema_version"))[0]["v"]
        report(OK if version == db.SCHEMA_VERSION else WARN,
               f"database: {db.describe()} connected, schema v{version} (code expects v{db.SCHEMA_VERSION}; upgrades itself on start)")
    except Exception:
        report(OK, f"database: {db.describe()} connected, empty: the bot creates the tables on first start")
    finally:
        await db.dispose()


async def main() -> int:
    check_config()
    async with httpx.AsyncClient(timeout=20) as client:
        if config.TELEGRAM_TOKEN:
            await check_telegram(client)
        if config.ALCHEMY_API_KEY and config.WEBHOOKS:
            await check_alchemy(client)
            await check_etherscan(client)
    await check_database()
    fails, warns = results.count(FAIL), results.count(WARN)
    print(f"\n{fails} blocking problem(s), {warns} warning(s)")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
