# Dashboard nội bộ (Streamlit)

```bash
dashboard/run_dashboard.sh        # lần đầu tự tạo dashboard/.venv và cài thư viện; mở http://127.0.0.1:8501
```
Chỉ nghe trên `127.0.0.1`, không có đăng nhập: nó đọc được toàn bộ database nên đừng mở ra ngoài (nếu chạy trên VPS, truy cập qua SSH tunnel).

| Tab | Nội dung |
|---|---|
| Live Feed | 50 consensus alert và 50 signal mới nhất, có thẻ mạng `[ETH]`/`[ARB]`/`[BSC]`; tự làm mới (sidebar: 5/10/30/60 giây hoặc tắt) |
| Wallets | mọi ví kèm `wallet_metrics`: trạng thái, điểm, Realized PnL, Cost Basis, số token đang giữ, cờ chất lượng dữ liệu ("estimated", "oversold", "no metrics yet"); lọc theo mạng và trạng thái |
| System Health | hàng đợi, độ trễ (p50/p95), số webhook/thông báo/consensus lấy từ `/metrics`; nếu app không chạy thì đọc hàng đợi thẳng từ database |

Biến môi trường (tùy chọn): `DASHBOARD_DATABASE_URL` (mặc định `DATABASE_URL`/`DATABASE_PATH` trong `.env`), `DASHBOARD_METRICS_URL` (mặc định `http://127.0.0.1:8000/metrics`), `METRICS_TOKEN`, `DASHBOARD_PORT`.

- Dashboard **chỉ đọc**: không tạo hay sửa bảng nào.
- Có môi trường riêng (`dashboard/.venv`) vì Streamlit cần starlette/uvicorn mới hơn bản FastAPI mà backend đang ghim; không cài chung.
- Test: `venv/bin/python -m pytest tests/test_dashboard_data.py` (logic) và, sau `dashboard/.venv/bin/pip install -r dashboard/requirements-dev.txt`, `dashboard/.venv/bin/python -m pytest dashboard/tests` (chạy app thật bằng AppTest). Chạy trong Docker: xem `DOCKER.md`.
