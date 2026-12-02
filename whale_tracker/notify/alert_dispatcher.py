"""Outbound alert dispatcher — gửi cảnh báo qua Telegram HTTP API.

Module này đọc biến môi trường ``WEBHOOKS_JSON`` theo **định dạng danh sách**::

    WEBHOOKS_JSON='[{"name":"AI_crypto","url":"https://api.telegram.org/bot<TOKEN>/sendMessage?chat_id=<ID>"}]'

và cung cấp hàm ``send_alert(name, text)`` để gửi tin nhắn tới đúng webhook theo tên.

⚠️  Lưu ý quan trọng về đặt tên biến môi trường
-------------------------------------------------
File ``ingest/webhook.py`` cũng đọc ``WEBHOOKS_JSON``, nhưng dành cho **inbound**
Alchemy webhook (format dict ``{"chain": {"id":..., "signing_key":...}}``).
Module này phục vụ luồng **outbound** Telegram và dùng **format list** riêng.
Nếu hai luồng cùng tồn tại trong một app, hãy đặt tên biến khác nhau
(ví dụ: ``ALERT_WEBHOOKS_JSON``) để tránh nhầm lẫn.

Dependencies:
    - ``httpx``   (có sẵn trong requirements.txt)
    - ``pydantic`` (kéo theo bởi FastAPI, không cần cài thêm)
"""

from __future__ import annotations

import logging
import os
from typing import Dict, List, Optional

import httpx
from pydantic import BaseModel, HttpUrl, ValidationError, field_validator

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Cấu hình môi trường: tên biến và timeout mặc định
# ---------------------------------------------------------------------------

_ENV_KEY = "WEBHOOKS_JSON"         # tên biến môi trường chứa danh sách webhooks
_REQUEST_TIMEOUT = 10.0            # giây — đủ dài cho Telegram API, không treo quá lâu
_MAX_TEXT_LENGTH = 4096            # giới hạn ký tự của Telegram sendMessage


# ---------------------------------------------------------------------------
# Schema Pydantic — validate mỗi entry trong danh sách webhooks
# ---------------------------------------------------------------------------

class WebhookEntry(BaseModel):
    """Một entry trong WEBHOOKS_JSON.

    Attributes:
        name: Tên định danh duy nhất, dùng để tra cứu trong ``send_alert``.
        url:  URL đầy đủ gọi sendMessage của Telegram Bot API.
              Bắt buộc phải bắt đầu bằng ``https://``.
    """

    name: str
    url: HttpUrl

    @field_validator("name")
    @classmethod
    def name_must_not_be_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Trường 'name' không được để trống.")
        return v.strip()

    @field_validator("url", mode="before")
    @classmethod
    def url_must_be_https(cls, v: object) -> object:
        s = str(v)
        if not s.startswith("https://"):
            raise ValueError(f"URL webhook phải dùng HTTPS, nhận được: {s!r}")
        return v


# ---------------------------------------------------------------------------
# Load & parse WEBHOOKS_JSON tại import time (hoặc gọi lại khi reload)
# ---------------------------------------------------------------------------

def load_webhooks(env_key: str = _ENV_KEY) -> Dict[str, str]:
    """Parse biến môi trường chứa danh sách webhook Telegram.

    Trả về dict ``{name: url_string}`` để tra cứu O(1) theo tên.
    Mọi lỗi parse/validate đều được log và bỏ qua (không raise) —
    kết quả là dict rỗng và ``send_alert`` sẽ log warning thay vì crash.

    Args:
        env_key: Tên biến môi trường. Mặc định là ``WEBHOOKS_JSON``.

    Returns:
        ``{"AI_crypto": "https://api.telegram.org/bot.../sendMessage?..."}``
    """
    raw = os.environ.get(env_key, "").strip()

    # --- Fallback khi chạy trong môi trường test / CI chưa set biến
    if not raw:
        logger.debug(
            "Biến môi trường '%s' chưa được đặt — alert dispatcher ở chế độ no-op. "
            "Đây là hành vi bình thường trong môi trường test.",
            env_key,
        )
        return {}

    # --- Parse JSON
    import json  # import local để tránh vòng lặp nếu module được load sớm

    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        logger.error(
            "Không thể parse '%s' (JSONDecodeError: %s). "
            "Kiểm tra dấu ngoặc kép và escape trong file .env.",
            env_key, exc,
        )
        return {}

    if not isinstance(parsed, list):
        logger.error(
            "'%s' phải là JSON array (list), nhận được %s. "
            "Ví dụ đúng: '[{\"name\":\"...\",\"url\":\"...\"}]'",
            env_key, type(parsed).__name__,
        )
        return {}

    # --- Validate từng entry bằng Pydantic
    registry: Dict[str, str] = {}
    seen_names: set[str] = set()

    for idx, item in enumerate(parsed):
        try:
            entry = WebhookEntry.model_validate(item)
        except ValidationError as exc:
            logger.error(
                "Entry #%d trong '%s' không hợp lệ và sẽ bị bỏ qua:\n%s",
                idx, env_key, exc,
            )
            continue

        if entry.name in seen_names:
            logger.warning(
                "Entry #%d: tên '%s' bị trùng lặp trong '%s' — entry sau ghi đè entry trước.",
                idx, entry.name, env_key,
            )
        seen_names.add(entry.name)
        registry[entry.name] = str(entry.url)   # HttpUrl → str để dùng với httpx
        logger.debug("Đã đăng ký webhook '%s'.", entry.name)

    logger.info(
        "Alert dispatcher: đã load %d webhook(s) từ '%s': [%s]",
        len(registry), env_key, ", ".join(registry),
    )
    return registry


# Module-level registry — được build một lần khi import.
# Gọi ``reload_webhooks()`` nếu muốn refresh mà không restart process.
_REGISTRY: Dict[str, str] = load_webhooks()


def reload_webhooks(env_key: str = _ENV_KEY) -> None:
    """Rebuild registry từ biến môi trường hiện tại (dùng khi test hoặc hot-reload).

    Ví dụ::

        os.environ["WEBHOOKS_JSON"] = '[{"name":"test","url":"https://..."}]'
        reload_webhooks()
    """
    global _REGISTRY
    _REGISTRY = load_webhooks(env_key)


# ---------------------------------------------------------------------------
# Hàm gửi alert bất đồng bộ
# ---------------------------------------------------------------------------

async def send_alert(
    name: str,
    text: str,
    *,
    parse_mode: str = "HTML",
    disable_web_page_preview: bool = True,
    timeout: float = _REQUEST_TIMEOUT,
) -> bool:
    """Gửi tin nhắn văn bản tới webhook Telegram đã đăng ký theo tên.

    Hàm này là **non-blocking** và an toàn khi gọi từ bất kỳ async context nào.
    Không raise exception — mọi lỗi đều được log để tránh làm crash luồng xử lý
    event chính.

    Args:
        name:                    Tên webhook, phải khớp với ``name`` trong ``WEBHOOKS_JSON``.
        text:                    Nội dung tin nhắn (HTML hoặc plain text).
        parse_mode:              ``"HTML"`` (mặc định) hoặc ``"MarkdownV2"``.
        disable_web_page_preview: Tắt preview link trong Telegram (mặc định True).
        timeout:                 Timeout tính bằng giây cho HTTP request.

    Returns:
        ``True`` nếu Telegram API xác nhận thành công, ``False`` trong mọi lỗi khác.

    Example::

        await send_alert("AI_crypto", "🔴 <b>WHALE ALERT</b>\\nETH mua $500,000")
    """
    # --- Tra cứu URL
    url = _REGISTRY.get(name)
    if not url:
        logger.warning(
            "send_alert: không tìm thấy webhook có tên '%s'. "
            "Các tên đã đăng ký: [%s]. "
            "Kiểm tra WEBHOOKS_JSON và gọi reload_webhooks() nếu vừa cập nhật.",
            name, ", ".join(_REGISTRY) or "(trống)",
        )
        return False

    # --- Cắt ngắn text nếu vượt giới hạn Telegram
    if len(text) > _MAX_TEXT_LENGTH:
        logger.warning(
            "Tin nhắn tới '%s' dài %d ký tự, vượt giới hạn Telegram %d — sẽ bị cắt ngắn.",
            name, len(text), _MAX_TEXT_LENGTH,
        )
        text = text[: _MAX_TEXT_LENGTH - 3] + "..."

    # --- Gửi HTTP request
    payload = {
        "text": text,
        "parse_mode": parse_mode,
        "disable_web_page_preview": disable_web_page_preview,
    }

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(url, json=payload)

        # Telegram trả về {"ok": true, "result": {...}} khi thành công
        if response.status_code == 200:
            data = response.json()
            if data.get("ok"):
                logger.debug(
                    "Đã gửi alert tới webhook '%s' (message_id=%s).",
                    name, data.get("result", {}).get("message_id"),
                )
                return True
            # HTTP 200 nhưng ok=false (hiếm, nhưng có thể xảy ra)
            logger.error(
                "Telegram API từ chối request tới '%s' (HTTP 200 nhưng ok=false): %s",
                name, data,
            )
            return False

        # HTTP 4xx/5xx
        _log_telegram_http_error(name, response)
        return False

    except httpx.TimeoutException:
        logger.error(
            "Timeout sau %.1fs khi gửi alert tới webhook '%s' — Telegram API không phản hồi.",
            timeout, name,
        )
        return False

    except httpx.RequestError as exc:
        logger.error(
            "Lỗi mạng khi gửi alert tới webhook '%s': %s",
            name, exc,
        )
        return False


def _log_telegram_http_error(name: str, response: httpx.Response) -> None:
    """Log lỗi HTTP từ Telegram API với đầy đủ thông tin để debug."""
    try:
        body = response.json()
        description = body.get("description", response.text)
        error_code = body.get("error_code", response.status_code)
    except Exception:
        description = response.text[:200]
        error_code = response.status_code

    # Các lỗi thường gặp — hướng dẫn cụ thể để dễ debug
    hints: Dict[int, str] = {
        400: "Kiểm tra parse_mode, chat_id và định dạng tin nhắn.",
        401: "Bot token không hợp lệ hoặc đã bị thu hồi — kiểm tra URL trong WEBHOOKS_JSON.",
        403: "Bot bị block hoặc không có quyền gửi vào chat này.",
        429: "Rate limit — Telegram yêu cầu nghỉ trước khi gửi tiếp.",
    }
    hint = hints.get(error_code, "")

    logger.error(
        "Telegram API trả về lỗi %s cho webhook '%s': %s. %s",
        error_code, name, description, hint,
    )


# ---------------------------------------------------------------------------
# Tiện ích: broadcast tới tất cả webhooks đã đăng ký
# ---------------------------------------------------------------------------

async def broadcast_alert(text: str, **kwargs) -> Dict[str, bool]:
    """Gửi cùng một tin nhắn tới **tất cả** webhooks đã đăng ký song song.

    Args:
        text:    Nội dung tin nhắn.
        **kwargs: Mọi tham số keyword hợp lệ của :func:`send_alert`
                  (``parse_mode``, ``timeout``, …).

    Returns:
        Dict ``{name: True/False}`` — kết quả gửi cho từng webhook.

    Example::

        results = await broadcast_alert("🟡 Hệ thống vào chế độ bảo trì.")
    """
    import asyncio

    if not _REGISTRY:
        logger.warning("broadcast_alert: registry rỗng — không có webhook nào được gửi.")
        return {}

    tasks = {name: send_alert(name, text, **kwargs) for name in _REGISTRY}
    results_list = await asyncio.gather(*tasks.values(), return_exceptions=True)

    results: Dict[str, bool] = {}
    for name, result in zip(tasks, results_list):
        if isinstance(result, Exception):
            logger.error("broadcast_alert: lỗi không mong đợi với webhook '%s': %s", name, result)
            results[name] = False
        else:
            results[name] = bool(result)

    return results


# ---------------------------------------------------------------------------
# Standalone smoke-test: python -m notify.alert_dispatcher
# ---------------------------------------------------------------------------

if __name__ == "__main__":  # pragma: no cover
    import asyncio
    import json

    print("=== Smoke-test: load_webhooks ===")

    # Test 1: biến không set → dict rỗng
    os.environ.pop("WEBHOOKS_JSON", None)
    result = load_webhooks()
    assert result == {}, f"FAIL test1: {result}"
    print("[PASS] Biến không set → registry rỗng.")

    # Test 2: JSON không hợp lệ → dict rỗng
    os.environ["WEBHOOKS_JSON"] = "not valid json"
    result = load_webhooks()
    assert result == {}, f"FAIL test2: {result}"
    print("[PASS] JSON không hợp lệ → registry rỗng.")

    # Test 3: JSON là dict (sai format) → dict rỗng
    os.environ["WEBHOOKS_JSON"] = '{"name":"x","url":"https://example.com"}'
    result = load_webhooks()
    assert result == {}, f"FAIL test3: {result}"
    print("[PASS] JSON là dict (không phải list) → registry rỗng.")

    # Test 4: URL http:// (không phải https) → entry bị bỏ qua
    os.environ["WEBHOOKS_JSON"] = '[{"name":"bad","url":"http://api.telegram.org/bot"}]'
    result = load_webhooks()
    assert result == {}, f"FAIL test4: {result}"
    print("[PASS] URL không phải HTTPS → entry bị bỏ qua.")

    # Test 5: entry hợp lệ
    test_url = "https://api.telegram.org/botTOKEN/sendMessage?chat_id=123"
    os.environ["WEBHOOKS_JSON"] = json.dumps([{"name": "AI_crypto", "url": test_url}])
    result = load_webhooks()
    assert "AI_crypto" in result, f"FAIL test5: {result}"
    assert result["AI_crypto"] == test_url, f"FAIL test5 url mismatch: {result}"
    print("[PASS] Entry hợp lệ → đăng ký thành công.")

    # Test 6: send_alert → tên không tồn tại → False (không raise)
    reload_webhooks()  # rebuild từ env đã set ở test5

    async def _run_test6() -> None:
        ok = await send_alert("khong_ton_tai", "test")
        assert ok is False, "FAIL test6: phải trả False khi tên không tồn tại"
        print("[PASS] send_alert với tên không tồn tại → False.")

    asyncio.run(_run_test6())

    print("\nTất cả smoke-tests đều PASS.")
