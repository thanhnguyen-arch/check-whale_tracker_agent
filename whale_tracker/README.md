# Whale Tracker

Theo dõi ví cá mập on-chain (Ethereum / Arbitrum / BSC) qua Alchemy webhook, chấm điểm ví bằng FIFO PnL,
gom đồng thuận nhiều ví và gửi cảnh báo Telegram. Có dashboard Streamlit nội bộ.

## Cấu trúc

```
whale_tracker/
├── api/            FastAPI app (api/main.py)  -> whale_tracker.api.main:app
├── bot/            Telegram bot (bot/telegram_bot.py)
├── core/           config.py, chains.py (registry mạng), llm.py, log_utils.py
├── db/             connection.py (engine + pool), repositories.py (CRUD), schema.py (ORM), database.py (facade Database)
├── ingest/         webhook receiver (xác thực HMAC) + worker xử lý hàng đợi
├── pipeline/       normalize -> netflow -> classify -> price -> save
├── pricing/        DexScreener, giá lịch sử
├── signals/        engine, scoring, filters, aggregation (đồng thuận)
├── wallets/        FIFO accounting, PnL, scoring, backfill lịch sử
├── notify/         notifier Telegram
├── tracking/       outcome 1h/24h/7d và /report
├── observability/  Prometheus /metrics
├── mempool/        listener mempool (tuỳ chọn, tiến trình riêng)
├── dashboard/      Streamlit dashboard (image riêng)
├── scripts/        preflight, fake_webhook, recalculate_pnl, backfill_wallet, ...
├── models.py       dataclass / Pydantic / TypedDict dùng chung
└── tests/          pytest
```

Gói phải import được dưới tên `whale_tracker`, nên **lệnh luôn chạy từ thư mục cha của `whale_tracker/`**
(thư mục chứa nó), hoặc dùng các script `run_*.sh` bên dưới (tự `cd` đúng chỗ).

## Chạy nhanh (không Docker)

```bash
cd whale_tracker
python3 -m venv venv && venv/bin/pip install -r requirements.txt     # lần đầu
cp .env.example .env && chmod 600 .env                                # điền TELEGRAM_TOKEN, ALLOWED_CHAT_IDS, ALCHEMY_*, WEBHOOKS_JSON
./run_preflight.sh        # kiểm tra cấu hình/kết nối, không in bí mật; phải "0 blocking problem(s)"
./run_backend.sh          # backend ở http://127.0.0.1:8000  (kiểm tra: curl localhost:8000/health)
dashboard/run_dashboard.sh   # dashboard ở http://127.0.0.1:8501 (venv riêng, tự tạo lần đầu)
```

Tương đương thủ công, từ thư mục cha:
```bash
whale_tracker/venv/bin/python -m uvicorn whale_tracker.api.main:app --host 127.0.0.1 --port 8000
whale_tracker/venv/bin/python -m whale_tracker.scripts.preflight
```

Không đặt `DATABASE_URL` thì dùng SQLite (`whale_tracker.db`); đặt `DATABASE_URL` (Supabase, pooler cổng 6543) để dùng PostgreSQL.

## Chạy bằng Docker

```bash
cd whale_tracker
cp .env.example .env      # điền giá trị thật
docker compose build
docker compose run --rm --no-deps bot_backend python -m whale_tracker.scripts.preflight
docker compose up -d      # backend :8000 (loopback) + dashboard :8501
```
Chi tiết (VPS, HTTPS proxy, mempool): `DOCKER.md`. Hướng dẫn thử với Alchemy thật: `LIVE_TEST_GUIDE.md`.

## Bí mật

Mọi khoá/token đọc từ biến môi trường (`.env`, không commit). Webhook Alchemy bắt buộc chữ ký HMAC-SHA256
(`X-Alchemy-Signature`) khớp `signing_key` trong `WEBHOOKS_JSON`. Nếu từng để lộ token/khoá, hãy tạo lại.

## Test

```bash
cd whale_tracker
venv/bin/python -m pytest tests -q
# dashboard (cần dashboard/.venv, xem DASHBOARD.md):
dashboard/.venv/bin/python -m pytest dashboard/tests -q
```

## Tài liệu khác

`DOCKER.md` · `LIVE_TEST_GUIDE.md` · `DASHBOARD.md` · `AGGREGATION.md` · `OUTCOMES.md` · `METRICS.md`
(các file `WEEK*_*.md` là nhật ký phát triển cũ, có thể nhắc tên module trước khi tái cấu trúc).
