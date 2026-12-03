# Live test E2E: webhook Alchemy thật → Telegram thật

Mục tiêu: một giao dịch on-chain của ví bạn theo dõi sinh ra một tin nhắn Telegram. Làm lần lượt từ trên xuống.

## 0. Chuẩn bị (một lần)
```bash
cd whale_tracker
venv/bin/pip install -r requirements.txt          # ccxt có thể lỗi trên Python 3.14; hiện chưa dùng, bỏ qua được
```
- **Telegram:** chat với `@BotFather` → `/newbot` → lấy token. Nhắn một tin bất kỳ cho bot, rồi mở `https://api.telegram.org/bot<TOKEN>/getUpdates` để lấy `chat.id`.
- **Alchemy:** lấy `ALCHEMY_API_KEY` (trang app) và `ALCHEMY_AUTH_TOKEN` (Dashboard → Webhooks → nút **AUTH TOKEN** góc trên phải).

## 1. Điền `.env` (file này đã nằm trong `.gitignore`)
```bash
cp .env.example .env && chmod 600 .env
```
| Bạn cần | Biến thật trong dự án |
|---|---|
| `TELEGRAM_BOT_TOKEN` | `TELEGRAM_TOKEN` (tên `TELEGRAM_BOT_TOKEN` cũng được chấp nhận) |
| `ALCHEMY_WEBHOOK_SECRET` | `signing_key` của từng chain trong `WEBHOOKS_JSON` (mỗi webhook Alchemy có key riêng) |
| `RPC_URL` | `ALCHEMY_API_KEY` (hoặc `RPC_URL`) |

```env
TELEGRAM_TOKEN=123456:ABC...
ALLOWED_CHAT_IDS=<chat id của bạn>
ALCHEMY_API_KEY=...
ALCHEMY_AUTH_TOKEN=...
WEBHOOKS_JSON={"arbitrum":{"id":"wh_xxx","signing_key":"whsk_xxx"}}
USD_THRESHOLD=1        # chỉ để test: ngưỡng thấp để swap nhỏ cũng ra alert. Đặt lại 50000 sau khi test.
AGGREGATION_HOLD_SINGLES=false   # chỉ để test: gửi alert lẻ ngay (mặc định true = giữ tối đa 15 phút chờ đồng thuận)
```
`WEBHOOKS_JSON` điền ở bước 4 (cần webhook tạo xong mới có `id` và `signing_key`). Xác nhận file bị ignore: `git check-ignore -v .env`.

## 2. Chạy server (port 8000)
```bash
./run_backend.sh        # = python -m uvicorn whale_tracker.api.main:app, chạy từ thư mục cha
```
Thiếu biến nào server tự thoát ngay và in rõ biến đó. Kiểm tra: `curl localhost:8000/health` → `"bot":"running","worker":"running"`.

## 3. Mở tunnel HTTPS
```bash
brew install ngrok && ngrok config add-authtoken <token ngrok>   # một lần
ngrok http 8000
```
Lấy dòng `Forwarding  https://xxxx.ngrok-free.app -> http://localhost:8000`. Thay thế: `cloudflared tunnel --url http://localhost:8000`.
URL ngrok miễn phí **đổi mỗi lần chạy lại**; đổi thì phải sửa lại URL trong Alchemy.

## 4. Tạo webhook trên Alchemy
Dashboard → **Webhooks** → **Create Webhook** → loại **Address Activity** → chain **Arbitrum Mainnet**.
- **Webhook URL:** `https://xxxx.ngrok-free.app/webhook/arbitrum` (hoặc một URL chung `/webhook/alchemy` cho mọi chain; nếu dùng đuôi riêng thì `<chain>` phải trùng key trong `WEBHOOKS_JSON`)
- Địa chỉ: điền tạm một địa chỉ bất kỳ; sau này `/add` trong Telegram sẽ thêm ví qua API.
- Mở webhook vừa tạo, copy **Webhook ID** (`wh_...`) và **Signing Key** (`whsk_...`) vào `WEBHOOKS_JSON`, rồi **khởi động lại server** (bước 2).

## 5. Kiểm tra thông đường trước khi chờ giao dịch thật
```bash
venv/bin/python scripts/fake_webhook.py http://localhost:8000 arbitrum valid     # mong đợi 200
venv/bin/python scripts/fake_webhook.py http://localhost:8000 arbitrum invalid   # mong đợi 401
# (chạy từ thư mục whale_tracker/; script tự thêm thư mục cha vào sys.path)
```
Rồi trong Telegram: `/status`, sau đó `/add <địa chỉ ví> arbitrum`. Lệnh này kéo lịch sử ERC-20 của ví từ Etherscan (cần `ETHERSCAN_API_KEY`, xem `.env.example`; có thể mất vài phút với ví hoạt động nhiều), tính FIFO, chấm điểm rồi mới đăng ký ví lên webhook. BSC cần gói Etherscan trả phí.
**`/add` không chặn bot:** bot trả lời ngay "Đã nhận yêu cầu theo dõi ví...", việc đồng bộ chạy nền và bot nhắn lần hai khi xong (hoặc nêu rõ lỗi). Trong lúc chờ vẫn dùng các lệnh khác bình thường.
Dùng ví đang hoạt động nhiều, hoặc ví của bạn rồi tự thực hiện một swap nhỏ trên Arbitrum.

## 6. Quan sát
Mỗi dòng log của một event bắt đầu bằng `[tx=0x… wallet=0x…]`:
```bash
# trong terminal chạy server: lọc theo một tx
#   ... | grep 0x<tx_hash>
sqlite3 whale_tracker.db "select id,tx_hash,status,error from raw_events order by id desc limit 5;"
sqlite3 whale_tracker.db "select tx_hash,trade_type,side,value_usd,price_source from trades order by id desc limit 5;"
sqlite3 whale_tracker.db "select level,token_addr,price_at_signal,message from signals order by id desc limit 5;"
```
Nếu `AGGREGATION_HOLD_SINGLES=true` (mặc định), alert của một ví đơn lẻ bị giữ tối đa `WINDOW_SIZE_MINUTES` (15 phút) để chờ ví khác cùng mua; xem `select id,notify_state from signals order by id desc limit 5;` (`held` = đang giữ, `sent` = đã gửi).
Thành công: `raw_events.status = done`, có dòng `trades`, `signals`, và Telegram nhận tin (`Token: ETH`, `Price: $...`).

## Lỗi thường gặp
| Triệu chứng | Nguyên nhân |
|---|---|
| Alchemy báo 401 / log `Invalid signature` | `signing_key` sai chain, hoặc chưa restart sau khi sửa `.env` |
| 404 | chain trong URL không có trong `WEBHOOKS_JSON` |
| Không có request nào tới | URL ngrok đã đổi, thiếu đuôi `/webhook/alchemy` (hoặc `/webhook/arbitrum`), hoặc ví chưa được thêm vào webhook |
| `/add` báo "Could not subscribe" | `ALCHEMY_AUTH_TOKEN` hoặc `id` webhook sai |
| `trades` có dòng nhưng không có alert | dưới `USD_THRESHOLD`, hoặc đã chạm giới hạn alert/giờ của ví |
| Bot không trả lời | `ALLOWED_CHAT_IDS` không chứa chat id của bạn |

## Dọn dẹp
Tắt ngrok, tạm dừng hoặc xóa webhook trên Alchemy, đặt lại `USD_THRESHOLD` và `AGGREGATION_HOLD_SINGLES`. Nếu token/key lỡ lộ ra ngoài, tạo lại trên BotFather/Alchemy.
