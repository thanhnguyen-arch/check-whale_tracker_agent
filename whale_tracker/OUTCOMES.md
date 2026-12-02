# Outcome tracking và `/report`

## Cách hoạt động
Mỗi signal tạo ra một dòng `signal_outcomes`. Scheduler (asyncio task chạy cùng app) quét định kỳ, và khi signal đủ **1h / 24h / 7d** tuổi thì lấy giá hiện tại của token từ DexScreener rồi ghi:

| Cột | Ý nghĩa |
|---|---|
| `price_1h`, `price_24h`, `price_7d` | giá USD của token lúc lấy mẫu |
| `pct_1h`, `pct_24h`, `pct_7d` | % thay đổi giá so với `signals.price_at_signal` (giá thô, chưa tính chiều mua/bán) |

- Chỉ lấy mẫu trong **cửa sổ** sau mốc: 1h → 15 phút, 24h → 2 giờ, 7d → 12 giờ. DexScreener không có giá lịch sử, nên nếu app tắt quá lâu thì mốc đó **để trống (NULL)** thay vì ghi giá sai.
- Cùng một token → một request giá cho mỗi lần quét. Giá được cache (`PRICE_CACHE_TTL_SECONDS`), lỗi 429/5xx/timeout được thử lại với backoff 1s, 2s, 4s, 8s (có jitter, tôn trọng `Retry-After`).
- Ghi không bao giờ ghi đè, nên chạy nhiều bản app cũng an toàn.

## Cấu hình (`.env`)
| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `OUTCOME_TRACKING_ENABLED` | `true` | bật/tắt scheduler |
| `OUTCOME_SCAN_INTERVAL_SECONDS` | `60` | chu kỳ quét; cũng là sai số tối đa của mốc giá (đừng đặt lớn hơn ~5 phút) |
| `REPORT_WIN_THRESHOLD_PCT` | `1.0` | signal "thắng" nếu PnL > ngưỡng này |

## `/report`
Trả về: số signal trong 24h và 7d; tỷ lệ thắng sau 1h và 24h (trong 7 ngày gần nhất); top 3 signal có PnL tốt nhất kèm ví phát tín hiệu.
**PnL = lãi nếu làm theo signal**: mua (long) khi ví mua, bán khống (short) khi ví bán, nên ví bán và giá giảm 10% là +10%. Lệnh nạp/rút không có chiều nên không tính vào tỷ lệ thắng. "unmeasured" là signal chưa có giá ở mốc đó (chưa đến hạn, hoặc đã lỡ cửa sổ).

## Test nhanh với dữ liệu giả (không cần mạng, không cần Telegram)
```bash
venv/bin/python scripts/outcome_demo.py      # tạo signal giả ở các độ tuổi khác nhau, quét 1 lần, in outcome + nội dung /report
venv/bin/python -m pytest tests/test_outcomes.py -q
```
Thử với ngưỡng/chu kỳ khác: `REPORT_WIN_THRESHOLD_PCT=5 venv/bin/python ...`. Để kiểm tra thủ công sau khi chạy thật: `sqlite3 whale_tracker.db "select signal_id,price_1h,pct_1h,price_24h,pct_24h from signal_outcomes order by id desc limit 5;"`.
