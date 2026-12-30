# Operations notes

## Signals to monitor

- `queue_depth` and `queue_utilization`: sustained growth indicates consumers are not keeping up.
- `paused`: admission is currently paused at the high watermark.
- `ewma_handler_latency_seconds`: smoothed handler duration.
- `failed_attempts` and `dead_lettered`: downstream instability or poison messages.

## Tuning

Start with a queue sized for a short burst, not an unlimited backlog. Set worker count based on downstream concurrency limits. Raise the high watermark only when memory headroom is known; keep the low watermark materially lower to provide hysteresis. Retry only transient failures and make handlers idempotent.

## Important limitations

This is an in-process asyncio reference implementation. Its queue, duplicate set, metrics and dead-letter callback are memory-resident. A process crash loses in-flight work and deduplication state. For production, replace these with a durable broker/store, persistent idempotency keys, bounded retry policy, alerting, and an explicit shutdown/recovery protocol. Do not claim exactly-once delivery from this sample.
