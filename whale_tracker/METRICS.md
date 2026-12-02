# Metrics (Prometheus)

`GET /metrics` trên cùng cổng 8000. Bật/tắt bằng `METRICS_ENABLED`; đặt `METRICS_TOKEN` thì scraper phải gửi `Authorization: Bearer <token>`.
Docker chỉ mở cổng trên `127.0.0.1`: nếu có reverse proxy HTTPS, **đừng proxy đường dẫn `/metrics` ra internet** (hoặc bắt buộc `METRICS_TOKEN`).

| Metric | Loại | Ý nghĩa |
|---|---|---|
| `whale_raw_events_status{status}` | gauge | số event trong hàng đợi: `pending`, `processing`, `error` (luôn có, 0 nếu rỗng) |
| `whale_raw_events_oldest_pending_age_seconds` | gauge | tuổi event PENDING cũ nhất: đo độ trễ hàng đợi |
| `whale_signals_held` | gauge | signal đang chờ trong cửa sổ aggregation |
| `whale_event_to_notify_seconds{kind,chain}` | histogram | từ lúc event xảy ra on-chain (block time) đến khi Telegram nhận được (`kind` = `signal`/`consensus`); **đã gồm thời gian giữ trong cửa sổ** |
| `whale_event_processing_latency_seconds{chain}` | histogram | từ lúc nhận webhook đến khi Telegram nhận được tin (đã gồm thời gian giữ trong cửa sổ aggregation) |
| `whale_pipeline_duration_seconds{chain}` | histogram | từ lúc nhận webhook đến khi pipeline xong: chỉ phần xử lý của hệ thống (không gồm thời gian giữ và Telegram) |
| `whale_consensus_alerts_total{chain,side,strength,kind}` | counter | số consensus đã phát (`kind` = `new`/`upgrade`) |
| `whale_signals_created_total{chain,level,side}` | counter | signal đã tạo |
| `whale_notifications_total{kind,outcome}` | counter | thông báo gửi `sent`/`failed` (đếm một lần cho mỗi tin, không phải mỗi chat) |
| `whale_webhooks_received_total{chain,result}` | counter | `accepted`, `bad_signature`, `bad_json`, `storage_error`, `unknown_chain`, `unexpected_shape` (not an ADDRESS_ACTIVITY payload) |
| `whale_raw_events_processed_total{chain,outcome}` | counter | worker xử lý xong: `done`/`error` |
| `whale_db_up` | gauge | 1 nếu lần scrape này đọc được DB |

Các gauge hàng đợi được đọc từ DB đúng lúc scrape (3 truy vấn nhẹ). Nhãn chỉ nhận giá trị từ cấu hình của bạn (chain, trạng thái...), không bao giờ từ dữ liệu request hay địa chỉ ví/token, nên số chuỗi thời gian luôn bị chặn.

## Prometheus
```yaml
scrape_configs:
  - job_name: whale-tracker
    scrape_interval: 15s
    metrics_path: /metrics
    # authorization: { credentials: "<METRICS_TOKEN>" }
    static_configs: [{ targets: ["127.0.0.1:8000"] }]
```

## Gợi ý cảnh báo
```yaml
- alert: WhaleQueueBacklog          # worker không theo kịp hoặc đã chết
  expr: whale_raw_events_oldest_pending_age_seconds > 120   # hoặc: whale_raw_events_status{status="pending"} > 50
  for: 2m
- alert: WhaleEventErrors
  expr: increase(whale_raw_events_processed_total{outcome="error"}[10m]) > 0
- alert: WhaleDatabaseDown
  expr: whale_db_up == 0
  for: 1m
- alert: WhaleTelegramFailing
  expr: increase(whale_notifications_total{outcome="failed"}[10m]) > 0
- alert: WhaleWebhookSignatureFailures   # sai signing key, hoặc ai đó đang dò endpoint
  expr: increase(whale_webhooks_received_total{result="bad_signature"}[10m]) > 5
- alert: WhaleSilent                # webhook im lặng quá lâu (chỉnh theo lưu lượng thực tế)
  expr: increase(whale_webhooks_received_total{result="accepted"}[6h]) == 0
```
p95 độ trễ end-to-end: `histogram_quantile(0.95, sum by (le, chain) (rate(whale_event_processing_latency_seconds_bucket[1h])))`. Với `AGGREGATION_HOLD_SINGLES=true`, signal lẻ sẽ dồn gần mốc 900s (15 phút): đó là chủ ý, không phải lỗi; theo dõi `kind="consensus"` để thấy độ trễ thật của tín hiệu mạnh.

## Bảo mật `/metrics`
`METRICS_ENABLED=false` tắt hẳn endpoint. Khi bật, hãy đặt `METRICS_TOKEN` (tạo bằng `openssl rand -hex 32`): thiếu token thì app vẫn chạy nhưng ghi cảnh báo khi khởi động. Cổng Docker chỉ mở trên `127.0.0.1`, và reverse proxy công khai không được chuyển tiếp đường dẫn `/metrics`.
Ba mốc độ trễ: `whale_event_to_notify_seconds` đo từ block time on-chain (gồm cả độ trễ phía Alchemy); `whale_event_processing_latency_seconds` đo từ lúc webhook tới; `whale_pipeline_duration_seconds` chỉ đo phần xử lý của hệ thống.
