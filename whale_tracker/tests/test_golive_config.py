"""The go-live packaging, checked as data: Docker Compose, the dashboard image, .env.example, required variables."""
import ast
import asyncio
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import yaml
from dotenv import dotenv_values

from whale_tracker.core import config
from whale_tracker.bot import telegram_bot
from whale_tracker.tests.dbutil import make_db

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
# The two core services always run; optional ones (the HTTPS proxy) live behind a compose profile and start only on request
SERVICES = {n: sv for n, sv in COMPOSE["services"].items() if "profiles" not in sv}
OPTIONAL = {n: sv for n, sv in COMPOSE["services"].items() if "profiles" in sv}


def run(coro):
    return asyncio.run(coro)


# ============================ Docker Compose ============================

def test_two_services_run_side_by_side_from_their_own_images():
    assert set(SERVICES) == {"bot_backend", "dashboard"}
    assert SERVICES["bot_backend"]["build"]["dockerfile"] == "Dockerfile"
    assert SERVICES["dashboard"]["build"]["dockerfile"] == "Dockerfile.dashboard"
    assert SERVICES["bot_backend"]["image"] != SERVICES["dashboard"]["image"]
    for service in SERVICES.values():
        assert (ROOT / service["build"]["dockerfile"]).exists() and service["restart"] == "unless-stopped"


def test_the_https_proxy_is_opt_in_and_forwards_nothing_but_the_webhook():
    assert set(OPTIONAL) == {"caddy", "redis", "mempool_listener"} and OPTIONAL["caddy"]["profiles"] == ["proxy"]
    assert OPTIONAL["caddy"]["ports"] == ["80:80", "443:443"]
    assert "./deploy/Caddyfile:/etc/caddy/Caddyfile:ro" in OPTIONAL["caddy"]["volumes"]
    caddyfile = "\n".join(l for l in (ROOT / "deploy" / "Caddyfile").read_text().splitlines() if not l.lstrip().startswith("#"))
    assert "{$DOMAIN}" in caddyfile and "handle /webhook/*" in caddyfile and "reverse_proxy bot_backend:8000" in caddyfile
    assert "metrics" not in caddyfile and 'respond "Not found" 404' in caddyfile        # everything else is a 404


def test_mempool_listener_and_redis_are_opt_in_and_redis_is_not_published():
    assert OPTIONAL["redis"]["profiles"] == OPTIONAL["mempool_listener"]["profiles"] == ["mempool"]
    assert "ports" not in OPTIONAL["redis"] and "ports" not in OPTIONAL["mempool_listener"]
    assert OPTIONAL["mempool_listener"]["environment"]["REDIS_URL"] == "redis://redis:6379/0"


def test_both_services_read_the_same_env_file_and_the_same_database_settings():
    assert SERVICES["bot_backend"]["env_file"] == SERVICES["dashboard"]["env_file"] == ".env"
    for service in SERVICES.values():
        assert service["environment"]["DATABASE_PATH"] == "/data/whale_tracker.db"      # same SQLite fallback
        assert "whale_data:/data" in service["volumes"]
    assert "whale_data" in COMPOSE["volumes"]
    assert "postgres" not in str(SERVICES).lower().replace("postgresql", "")            # Supabase is hosted: no DB container


def test_no_secret_is_written_into_the_compose_file():
    """Secrets live only in .env: the only variables compose sets itself are non-secret plumbing."""
    for name, service in SERVICES.items():
        assert set(service["environment"]) <= {"DATABASE_PATH", "DASHBOARD_METRICS_URL"}, name
    assert not re.search(r"postgresql://\S+:\S+@", (ROOT / "docker-compose.yml").read_text())


def test_the_dashboard_reaches_the_backend_by_service_name_not_localhost():
    assert SERVICES["dashboard"]["environment"]["DASHBOARD_METRICS_URL"] == "http://bot_backend:8000/metrics"


def test_ports_the_api_is_loopback_only_and_the_dashboard_port_is_published_safely_by_default():
    assert SERVICES["bot_backend"]["ports"] == ["127.0.0.1:8000:8000"]
    (mapping,) = SERVICES["dashboard"]["ports"]
    assert mapping == "${DASHBOARD_BIND:-127.0.0.1}:${DASHBOARD_PORT:-8501}:8501"      # reachable, but not open to the network unless asked


def test_the_dashboard_image_listens_on_all_addresses_inside_the_container_on_8501():
    dockerfile = (ROOT / "Dockerfile.dashboard").read_text()
    assert "EXPOSE 8501" in dockerfile and '"--server.address", "0.0.0.0"' in dockerfile and '"--server.port", "8501"' in dockerfile
    assert "USER app" in dockerfile and "HEALTHCHECK" in dockerfile


# ============================ the dashboard image carries everything it imports ============================

def import_closure(entry_files):
    seen, todo = set(), list(entry_files)
    while todo:
        f = todo.pop()
        if f in seen:
            continue
        seen.add(f)
        for node in ast.walk(ast.parse(f.read_text())):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
                names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
            else:
                names = []
            for name in names:
                parts = name.split(".")
                if parts and parts[0] == "whale_tracker":
                    parts = parts[1:]
                    root_init = ROOT / "__init__.py"
                    if root_init.exists():
                        todo.append(root_init)
                if not parts:
                    continue
                for candidate in (ROOT.joinpath(*parts).with_suffix(".py"), ROOT.joinpath(*parts, "__init__.py"),
                                  f.parent / f"{name}.py"):
                    if candidate.exists():
                        todo.append(candidate)
                for i in range(1, len(parts)):                      # parent packages are imported too
                    init = ROOT.joinpath(*parts[:i], "__init__.py")
                    if init.exists():
                        todo.append(init)
    return seen


def copied_by(dockerfile_text):
    """Files/dirs (relative to the project) the Dockerfile COPYs into the image."""
    copied = set()
    for line in dockerfile_text.splitlines():
        if line.startswith("COPY "):
            *sources, destination = line.split()[1:]
            for source in sources:
                if destination.endswith("/") and not source.endswith("/"):
                    copied.add(source)
                else:
                    copied.add(source)
    return copied


def test_every_backend_module_the_dashboard_imports_is_copied_into_its_image():
    entry = [ROOT / "dashboard" / name for name in ("app.py", "queries.py", "metrics_view.py")]
    needed = {f.relative_to(ROOT).as_posix() for f in import_closure(entry)}
    copied = copied_by((ROOT / "Dockerfile.dashboard").read_text())
    covered = lambda path: path in copied or any(path.startswith(c) for c in copied if c.endswith("/"))
    missing = sorted(p for p in needed if not covered(p))
    assert missing == [], f"imported by the dashboard but not COPYed into its image: {missing}"
    assert {"core/config.py", "core/chains.py", "db/connection.py", "db/repositories.py", "pipeline/token_meta.py"} <= needed


def requirement_names(path):
    lines = [l.strip() for l in path.read_text().splitlines() if l.strip() and not l.strip().startswith(("#", "-"))]
    return {re.split(r"[=<>\[]", l)[0].lower() for l in lines}


def test_the_dashboard_image_installs_only_runtime_dependencies():
    runtime = requirement_names(ROOT / "dashboard" / "requirements.txt")
    assert "streamlit" in runtime and "pytest" not in runtime
    assert "-r requirements.txt" in (ROOT / "dashboard" / "requirements-dev.txt").read_text()
    assert not {"fastapi", "uvicorn", "python-telegram-bot", "web3"} & runtime      # the conflicting API stack never enters this image


# ============================ .env.example: Supabase region and BSC ============================

def test_env_example_points_supabase_at_the_ap_southeast_2_pooler():
    text = (ROOT / ".env.example").read_text()
    assert "aws-0-ap-southeast-2.pooler.supabase.com:6543" in text and "ap-southeast-1" not in text


def test_bsc_is_not_enabled_in_the_example_configuration():
    hooks = __import__("json").loads(dotenv_values(ROOT / ".env.example")["WEBHOOKS_JSON"])
    assert sorted(hooks) == ["arbitrum", "ethereum"]


def test_the_example_chains_validate_against_the_registry(monkeypatch):
    hooks = __import__("json").loads(dotenv_values(ROOT / ".env.example")["WEBHOOKS_JSON"])
    for k, v in dict(TELEGRAM_TOKEN="1:a", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t", RPC_URL="",
                     WEBHOOKS=hooks, _WEBHOOKS_ERROR=None, DATABASE_URL="").items():
        monkeypatch.setattr(config, k, v)
    assert config.collect_config_errors() == []


def test_adding_a_bsc_wallet_is_refused_while_bsc_is_not_enabled(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {c: {"id": "w", "signing_key": "k"} for c in ("ethereum", "arbitrum")})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))
    update = SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))
    run(telegram_bot.add_handle(update, SimpleNamespace(args=["0x" + "a" * 40, "bsc"])))
    reply = update.message.reply_text.await_args.args[0]
    assert "Unsupported chain" in reply and "ethereum, arbitrum" in reply and "bsc" not in reply.split("Configured:")[1]
    assert not telegram_bot.add_jobs.inflight(("bsc", "0x" + "a" * 40))


# ============================ the variables that are REQUIRED to boot ============================

BOOT = dict(TELEGRAM_TOKEN="123456:ABCdef", ALLOWED_CHAT_IDS=[111], ALCHEMY_API_KEY="key", ALCHEMY_AUTH_TOKEN="token",
            WEBHOOKS={"ethereum": {"id": "wh_1", "signing_key": "whsk_1"}}, RPC_URL="", _WEBHOOKS_ERROR=None, DATABASE_URL="")


def test_with_exactly_the_required_variables_the_app_boots(monkeypatch):
    for k, v in BOOT.items():
        monkeypatch.setattr(config, k, v)
    assert config.collect_config_errors() == []


@pytest.mark.parametrize("missing,variable", [
    ({"TELEGRAM_TOKEN": ""}, "TELEGRAM_TOKEN"),
    ({"ALLOWED_CHAT_IDS": []}, "ALLOWED_CHAT_IDS"),
    ({"WEBHOOKS": {}}, "WEBHOOKS_JSON"),
    ({"WEBHOOKS": {"ethereum": {"id": "wh_1"}}}, "signing_key"),
    ({"WEBHOOKS": {"ethereum": {"signing_key": "k"}}}, ".id"),
    ({"ALCHEMY_API_KEY": ""}, "ALCHEMY_API_KEY"),
    ({"ALCHEMY_AUTH_TOKEN": ""}, "ALCHEMY_AUTH_TOKEN"),
])
def test_each_required_variable_is_really_required(monkeypatch, missing, variable):
    for k, v in {**BOOT, **missing}.items():
        monkeypatch.setattr(config, k, v)
    assert any(variable in e for e in config.collect_config_errors())
