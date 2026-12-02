# Aggregation window và Consensus

Module: [signals/aggregation_engine.py](signals/aggregation_engine.py), nằm giữa `evaluate_trade()` và notifier.

**Luồng:** mỗi signal mới được "giữ" (`signals.notify_state = held`). Khi trong cửa sổ trượt `WINDOW_SIZE_MINUTES` có từ `CONSENSUS_MIN_WALLETS` ví **khác nhau** cùng mua (hoặc cùng bán) một token, hệ thống gửi **một** thông báo "PHÁT HIỆN ĐỒNG THUẬN" thay cho N thông báo lẻ. Ví vào thêm sau đó được gộp im lặng, trừ khi độ mạnh tăng cấp (LOW → MEDIUM → HIGH) thì gửi đúng một thông báo cập nhật. Hết cửa sổ mà chưa đủ ví thì signal được gửi riêng (một thông báo cho mỗi ví và token, dù ví đó giao dịch nhiều lần).

| Biến `.env` | Mặc định | Ý nghĩa |
|---|---|---|
| `WINDOW_SIZE_MINUTES` | `15` | độ dài cửa sổ (tên cũ `AGGREGATION_WINDOW_MINUTES` vẫn dùng được) |
| `CONSENSUS_MIN_WALLETS` | `3` | số ví tối thiểu, ≥ 2 (tên cũ `CONSENSUS_WALLET_COUNT` vẫn dùng được) |
| `AGGREGATION_ENABLED` | `true` | `false` = gửi mọi signal ngay như trước |
| `AGGREGATION_HOLD_SINGLES` | `true` | `true`: signal lẻ chờ hết cửa sổ (yên tĩnh nhưng trễ tối đa 15 phút); `false`: gửi ngay, rồi gửi thêm consensus nếu đủ ví |
| `AGGREGATION_FLUSH_INTERVAL_SECONDS` | `30` | chu kỳ nhả các signal đã hết cửa sổ |

**Độ mạnh** (thang 0–10; LOW < 5 ≤ MEDIUM < 7.5 ≤ HIGH): `2.0 × Σ độ tin cậy ví + 1.5 × log10(tổng USD / 10k)`, độ tin cậy = điểm ví / 100 giới hạn trong [0.2, 1.0]. Ví dụ: 3 ví trung bình, $150k → 4.8 LOW; 3 ví tốt (80) → 6.6 MEDIUM; 5 ví tốt, $1M → 10 HIGH.

**Lưu ý**
- Bộ đệm nằm trong DB nên signal đang giữ không mất khi restart; lần khởi động sau sẽ nhả những signal đã hết hạn.
- Giả định một tiến trình duy nhất (khóa `asyncio.Lock`), đúng với quy tắc một container của Docker/Telegram polling.
- Chỉ mua/bán có chiều mới gom; nạp/rút (không chiều) được gửi ngay. Mua và bán cùng token không gộp với nhau.
- Kiểm tra: `venv/bin/python -m pytest tests/test_aggregation.py -q`.
