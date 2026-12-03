# Chạy bằng Docker Compose (bot_backend + dashboard)

Hai service cùng đọc **một file `.env`** và cùng dùng **một database** (Supabase nếu có `DATABASE_URL`):

| Service | Làm gì | Truy cập |
|---|---|---|
| `bot_backend` | FastAPI, webhook Alchemy, bot Telegram, worker nền, `/metrics` | `http://127.0.0.1:8000` (chỉ máy chủ; Alchemy vào qua tunnel/HTTPS proxy) |
| `dashboard` | Streamlit nội bộ | `http://localhost:8501` |

## 1. Biến BẮT BUỘC trong `.env` để boot được
Thiếu bất kỳ biến nào, `bot_backend` dừng ngay và log ghi rõ biến nào thiếu.

| Biến | Lấy ở đâu |
|---|---|
| `TELEGRAM_TOKEN` | @BotFather → `/newbot` |
| `ALLOWED_CHAT_IDS` | chat id của bạn (nhắn bot, mở `https://api.telegram.org/bot<TOKEN>/getUpdates`) |
| `WEBHOOKS_JSON` | id + signing key của webhook Alchemy, ví dụ `{"ethereum":{"id":"wh_…","signing_key":"whsk_…"},"arbitrum":{…}}`; **chỉ liệt kê ETH và ARB** (BSC tắt) |
| `ALCHEMY_API_KEY` | Alchemy → app → API key |
| `ALCHEMY_AUTH_TOKEN` | Alchemy → Webhooks → nút AUTH TOKEN. Dùng để **thêm/xóa địa chỉ** qua Notify API; **không** dùng để xác minh chữ ký webhook (việc đó dùng `signing_key` của từng webhook trong `WEBHOOKS_JSON`) |

Không bắt buộc để boot nhưng cần cho tính năng:

| Biến | Cần cho |
|---|---|
| `DATABASE_URL` | dùng Supabase. Dạng pooler vùng **ap-southeast-2**: `postgresql://postgres.<project-ref>:<mật khẩu>@aws-0-ap-southeast-2.pooler.supabase.com:6543/postgres` (ký tự đặc biệt trong mật khẩu mã hóa %: `@` → `%40`; dấu `$` viết `$$`). Bỏ trống = SQLite trong volume Docker |
| `ETHERSCAN_API_KEY` | lệnh `/add` (nạp lịch sử ví). Không có key: app vẫn chạy, nhưng `/add` từ chối |
| `METRICS_TOKEN` | bảo vệ `/metrics` (`openssl rand -hex 32`); dashboard dùng chung token này |
| `USD_THRESHOLD=1`, `AGGREGATION_HOLD_SINGLES=false` | chỉ khi test live, để một swap nhỏ cũng ra alert ngay |

> `WEBHOOKS_JSON` cần id/key của webhook, mà webhook cần URL công khai. Thứ tự: mở tunnel (bước 3) → tạo webhook Alchemy trỏ tới `https://<tunnel>/webhook/arbitrum` → điền `WEBHOOKS_JSON` → `up`.
> Một URL cho mọi chain: `https://<tunnel>/webhook/alchemy` (chain được nhận ra bằng signing key khớp chữ ký). URL riêng từng chain `/webhook/ethereum`, `/webhook/arbitrum` vẫn dùng được.
> Dọn các dòng lẻ `host=`, `port=`, `database=`, `user=` trong `.env` (ứng dụng không dùng).

## 2. Build và chạy
```bash
cd whale_tracker
docker compose config -q          # kiểm tra cú pháp + .env (không in gì nếu ổn)
docker compose build              # 2 image: backend và dashboard
docker compose up -d
docker compose ps                 # cả hai phải "running", "healthy" sau ~30 giây
docker compose logs -f bot_backend            # dòng "Database initialized: ..." xác nhận kết nối Supabase
curl -s localhost:8000/health     # {"status":"ok",...}
```
Dashboard: mở **http://localhost:8501**.

Dừng: `docker compose down` (dữ liệu Supabase giữ nguyên). Cập nhật code: `docker compose up -d --build`.
Chạy test trong container backend: `docker compose run --rm --no-deps bot_backend python -m pytest whale_tracker/tests -q`.

## 3. Tunnel cho webhook Alchemy
```bash
ngrok http 8000      # lấy dòng "Forwarding https://xxxx.ngrok-free.app"; URL đổi mỗi lần chạy lại (bản miễn phí)
```
Webhook URL: `https://xxxx.ngrok-free.app/webhook/alchemy` (hoặc riêng từng chain: `/webhook/arbitrum`, `/webhook/ethereum`). Chi tiết: `LIVE_TEST_GUIDE.md`.

## 3b. Lệnh Telegram
| Lệnh | Tác dụng |
|---|---|
| `/track <địa chỉ> [chain] [nhãn]` | theo dõi ví (chain bỏ trống được nếu chỉ bật một chain); ví đã có thì chỉ đổi nhãn |
| `/untrack <địa chỉ> [chain]` | ngừng theo dõi |
| `/list` | danh sách ví đang theo dõi (kèm nhãn) |

`/add`, `/remove`, `/watchlist` là tên cũ, vẫn hoạt động. Mỗi cảnh báo có dòng 🔗 liên kết Etherscan/Arbiscan (Tx · Wallet · Token). Chỉ chat id trong `ALLOWED_CHAT_IDS` dùng được bot.

## 4. Cổng dashboard và bảo mật
Dashboard **không có đăng nhập** và đọc được toàn bộ database, nên mặc định chỉ mở ở `127.0.0.1:8501` (truy cập từ chính máy chạy Docker; trên VPS dùng `ssh -L 8501:127.0.0.1:8501 user@vps`). Muốn mở ra mạng: thêm `DASHBOARD_BIND=0.0.0.0` vào `.env`, **đồng thời** đặt firewall hoặc proxy có xác thực phía trước. Đổi cổng bằng `DASHBOARD_PORT`.

## 4b. Triển khai lên VPS (Ubuntu/Debian)
Điều kiện: một tên miền có A record trỏ về IP của VPS (Alchemy cần HTTPS công khai).
```bash
# 1. Cài Docker Engine + compose plugin (theo docs.docker.com/engine/install), mở firewall
sudo ufw allow OpenSSH && sudo ufw allow 80,443/tcp && sudo ufw enable

# 2. Đưa code lên (không đưa venv/.env qua git) rồi tạo .env TRÊN VPS, chmod 600
scp -r whale_tracker user@vps:~/ && ssh user@vps
cd whale_tracker && nano .env && chmod 600 .env     # thêm DOMAIN=bot.example.com và METRICS_TOKEN=$(openssl rand -hex 32)

# 3. Kiểm tra trước khi chạy (chỉ đọc, không in bí mật)
docker compose build
docker compose run --rm --no-deps bot_backend python -m whale_tracker.scripts.preflight   # phải "0 blocking problem(s)"

# 4. Chạy kèm HTTPS proxy
docker compose --profile proxy up -d
docker compose ps && curl -s https://bot.example.com/webhook/x -o /dev/null -w "%{http_code}\n"   # 404/401 = proxy đã sống
```
Rồi trong Alchemy: webhook loại **Address Activity**, URL `https://bot.example.com/webhook/alchemy`, bật Active.
`/metrics`, `/docs`, `/health` không ra internet (proxy chỉ chuyển `/webhook/*`).
**Trước khi bật trên VPS, tắt bản đang chạy ở máy cá nhân** (hai bản cùng polling một bot token sẽ tranh nhau: log báo `Telegram Conflict`).

## 5. Lưu ý
- **Một** container `bot_backend` thôi (hàng đợi, SQLite và Telegram polling nằm trong một tiến trình; chạy hai bản bị Telegram báo xung đột).
- Dùng `docker compose`, không dùng `docker run --env-file` (cách sau giữ nguyên dấu nháy quanh `WEBHOOKS_JSON`).
- Hai image tách riêng vì Streamlit cần starlette/uvicorn mới hơn bản FastAPI mà backend ghim.
- Sao lưu SQLite (chỉ khi không dùng Supabase): `docker compose exec bot_backend python -c "import sqlite3;sqlite3.connect('/data/whale_tracker.db').backup(sqlite3.connect('/data/backup.db'))"`.

## Máy không chạy được Docker Desktop (macOS 13)
Docker Desktop bản hiện tại không mở được trên macOS 13. Hãy chạy compose trên VPS (Docker Engine + plugin compose), hoặc dùng bản Docker Desktop cũ còn hỗ trợ macOS 13, hoặc chạy không qua Docker:
```bash
./run_backend.sh                                            # backend, http://127.0.0.1:8000
dashboard/run_dashboard.sh                                 # dashboard, http://127.0.0.1:8501
```
