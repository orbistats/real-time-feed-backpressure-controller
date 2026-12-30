<p align="center">
  <a href="https://orbistats.com"><img src="assets/banner.png" alt="Orbistats Real-Time Feed Backpressure Controller" width="100%"></a>
</p>

# Real-Time Feed Backpressure Controller

**Adaptive Flow Control · Queue Protection · Reliable Processing**

A practical Python reference implementation for protecting real-time sports-data consumers when incoming event rates exceed downstream processing capacity. It uses a bounded asynchronous queue, high/low watermarks, producer admission control, latency-aware pacing, retries, duplicate suppression and dead-letter handling.

> This repository is an independent engineering reference project. It is not an official Orbistats SDK or a claim of partnership. Orbistats is referenced as an example of a sports event feed that an application may consume using its documented customer API.

## 1. What is feed backpressure?

A real-time feed can publish updates faster than an application can validate, enrich, store, route or deliver them. If the producer keeps sending while consumers are slow, the application accumulates a backlog. An unbounded backlog can increase memory usage, increase end-to-end latency, trigger timeouts and eventually cause process failure.

**Backpressure** is the mechanism by which a downstream system communicates that it cannot safely accept more work at the current rate. Instead of accepting every event into an ever-growing buffer, the ingestion layer slows admission, pauses temporarily, or applies an explicitly chosen overload policy.

For sports data, bursts can happen around match starts, goals, score changes, market changes, high-profile events, reconnect snapshots or batch recovery. The correct response is not to silently discard important updates. A consumer should control the rate at which work enters its bounded processing system and make overload visible through metrics.

### Why a controller is useful

- **Protect memory:** a bounded queue gives the application a hard in-process buffer limit.
- **Protect downstream services:** admission slows when consumers fall behind.
- **Reduce oscillation:** separate high and low watermarks prevent rapid pause/resume flipping.
- **React to slow handlers:** an exponentially weighted moving average (EWMA) of processing latency adds pacing when work takes longer.
- **Handle transient failures:** retries use exponential backoff.
- **Make permanent failures visible:** exhausted events are sent to a dead-letter callback.
- **Support idempotent application logic:** duplicate event IDs are suppressed within the process lifetime.

### High/low watermark flow

1. Incoming events are accepted through a bounded queue.
2. When queue depth reaches the high watermark, the controller pauses new admission.
3. Workers continue draining the queue.
4. When depth falls to or below the low watermark, admission resumes.
5. Handler latency is measured and smoothed; the controller can add a small admission delay when latency is above its target.
6. If a handler repeatedly fails, the event is sent to the configured dead-letter callback.

The watermarks create hysteresis: the controller does not resume immediately after dropping one item below the high watermark. It waits for the queue to drain to a safer level.

## 2. Architecture

```text
Sports Event Feed
       |
       v
  Feed Adapter / Producer
       |
       v
+---------------------------+
| Backpressure Controller   |
| - high/low watermarks     |
| - pause/resume admission  |
| - latency EWMA pacing     |
+---------------------------+
       |
       v
+---------------------------+       +-------------------+
| Bounded asyncio Queue     | ----> | Consumer Workers  |
| fixed max capacity        |       | handler + retries |
+---------------------------+       +-------------------+
                                              |
                           +------------------+----------------+
                           |                  |                |
                           v                  v                v
                       Processed         Retry/backoff     Dead-letter
                       application       transient error   callback
```

### Main modules

| Module | Responsibility |
|---|---|
| `models.py` | Transport-neutral `FeedEvent` model and Orbistats message mapping |
| `controller.py` | Watermark state, pause/resume signal and latency-aware admission delay |
| `pipeline.py` | Bounded queue, async workers, retries, duplicate suppression and metrics |
| `orbistats.py` | Small REST pull adapter for the documented customer feed |
| `examples/synthetic_demo.py` | Local demonstration with clearly synthetic events |

## 3. Backpressure policy and tuning

The controller exposes `capacity`, `high_ratio`, `low_ratio`, `target_latency`, `max_delay` and `ewma_alpha`.

| Setting | Meaning | Starting point |
|---|---|---|
| `capacity` | Maximum queued events | Size for a short burst and available memory |
| `high_ratio` | Pause admission at this queue fraction | `0.80` |
| `low_ratio` | Resume admission at this queue fraction | `0.35` |
| `target_latency` | Desired handler latency in seconds | `0.25` |
| `max_delay` | Maximum added producer pacing delay | `0.25` seconds |
| `ewma_alpha` | Weight of newest latency sample | `0.20` |
| `workers` | Number of concurrent handlers | Set to downstream capacity |

These are example defaults, not universal production values. Measure the real workload before tuning. A database with a small connection pool may need fewer workers. CPU-heavy parsing may benefit from process-based execution rather than more asyncio tasks. If the queue remains near full, increase consumer capacity, reduce per-event work, or deliberately reduce upstream admission.

### Overload strategies

This project implements **producer pause / pacing** and bounded buffering. Other systems may choose among:

- **Reject:** return an explicit overload response to a caller that can retry.
- **Drop newest:** only for data where losing the newest sample is acceptable.
- **Drop oldest:** only for replaceable state snapshots, never as a default for important event history.
- **Coalesce:** merge multiple pending updates for the same entity when the domain semantics allow it.
- **Persist backlog:** move excess work to a durable broker or log.

Choose policy by data semantics. Scores, event status, prices and settlement-related messages may have different correctness requirements. Do not assume every feed message can be dropped or merged safely.

## 4. Quick start

Requires Python 3.10+.

```bash
git clone https://github.com/YOUR-ORG/real-time-feed-backpressure-controller.git
cd real-time-feed-backpressure-controller
python -m venv .venv
source .venv/bin/activate       # Windows: .venv\\Scripts\\activate
pip install -e '.[dev]'
python examples/synthetic_demo.py
pytest -q
```

### Use the pipeline in your application

```python
import asyncio, time
from feed_backpressure import BackpressurePipeline, FeedEvent

async def store_event(event: FeedEvent) -> None:
    # Replace with your async database or downstream service call.
    print("store", event.event_id)

async def main():
    pipeline = BackpressurePipeline(
        store_event,
        capacity=500,
        workers=8,
        max_retries=4,
    )
    await pipeline.start()
    try:
        event = FeedEvent(
            event_id="YOUR-EVENT-ID",
            payload={"sport": "Football", "dataType": "Livescore"},
            received_at=time.time(),
        )
        await pipeline.submit(event)
        await pipeline.join()
        print(pipeline.metrics())
    finally:
        await pipeline.close()

asyncio.run(main())
```

`submit()` waits while the controller is paused and also waits for space in the bounded queue. This is intentional: it applies pressure to the producer rather than allocating an unlimited in-memory backlog.

## 5. Orbistats integration context

[Orbistats](https://orbistats.com) provides sports data products and a customer feed for applications that need event information. The official documentation describes a unified feed delivered through REST pull, Server-Sent Events (SSE) and WebSocket. This repository focuses on the **consumer-side backpressure problem**: once an application receives feed messages, how does it avoid overwhelming its own workers and downstream systems?

### Verified customer feed details used here

The adapter in `src/feed_backpressure/orbistats.py` uses only the documented REST pull contract:

- Method and path: `GET /api/customer/provider-data`.
- Authentication header: `X-Customer-Key`.
- Query parameters: `limit` (documented range 1–1000; default 50), `since`, and optional `sourceName`.
- Response envelope includes `messages` and `cursor` (along with fields such as `ok`, `dataProvider`, `feedSource` and `total`).
- The returned `cursor` is passed as `since` on the next pull. Treat it as an opaque progress value; do not invent or increment it.
- Feed message data can include `orbistatsId`, `sport`, `league`, `name`, `status`, `live`, `score`, `markets` and `dataType`. Optional fields and payload shape can vary by message family and sport.
- The documented `dataType` examples include `Livescore`, `InPlay` and `PreMatch`.

Official references:

1. [Sports Data API — unified customer feed](https://docs.orbistats.com/products/sports-data-api.html)
2. [Sports Data Integration Guide](https://docs.orbistats.com/integration-guides/sports-data-integration.html)
3. [How Orbistats Works — REST, SSE and WebSocket](https://docs.orbistats.com/getting-started/how-orbistats-works.html)
4. [Real-Time API Overview](https://docs.orbistats.com/realtime-apis/realtime-api-overview.html)
5. [API Reference Overview](https://docs.orbistats.com/api-reference/index.html)

### REST pull example

```bash
curl -sS "$ORBISTATS_BASE_URL/api/customer/provider-data?limit=50&since=0" \
  -H "X-Customer-Key: $ORBISTATS_CUSTOMER_KEY"
```

Set the base URL and customer key supplied for your account. Do not assume a universal account host and do not commit credentials. Prefer the header over a query-string credential because URLs may be retained in logs.

```bash
export ORBISTATS_BASE_URL="YOUR_ACCOUNT_BASE_URL"
export ORBISTATS_CUSTOMER_KEY="YOUR_CUSTOMER_KEY"
```

Use the adapter:

```python
from feed_backpressure.orbistats import OrbistatsClient

client = OrbistatsClient()
events, next_cursor = client.pull(since=0, limit=50)
# Submit events to your running pipeline.
# Persist next_cursor only after your application has durably applied the batch.
```

The adapter maps `message.data.orbistatsId` to the local event identity and retains the outer message `id` as optional metadata. It does not assume that a display name or start time is a stable identifier.

### Where backpressure fits with realtime transports

Orbistats documentation also describes SSE at `GET` or `POST /api/customer/provider-data/stream` with `provider-event` frames and `Last-Event-ID` resume, and WebSocket at `/api/customer/ws` with `hello` and `provider-event` frames. This repository does not implement those streaming clients. A production SSE/WebSocket consumer can feed decoded events into the same bounded pipeline, but should preserve the transport's documented resume position and only advance it after the application has safely processed the corresponding work.

For REST, persist the returned `cursor` only after the batch is durably processed. Do not conflate the REST cursor with the WebSocket/SSE feed `version`, and do not manufacture cursor values.

## 6. Synthetic sample data

`examples/synthetic_demo.py` creates local events with IDs such as `SYN-000`. These are **synthetic demonstration records**, not live Orbistats messages, not copied customer data and not a claim about current fixtures, scores or markets. The example does not call the internet and requires no API key.

## 7. Metrics and observability

Call `pipeline.metrics()` to retrieve a dictionary containing:

| Metric | Interpretation |
|---|---|
| `queue_depth` | Number of queued events at the instant sampled |
| `queue_capacity` | Maximum in-memory queue size |
| `queue_utilization` | Queue depth divided by capacity |
| `paused` | Whether admission is paused at the high watermark |
| `ewma_handler_latency_seconds` | Smoothed handler duration |
| `admission_delay_seconds` | Additional latency-aware pacing delay |
| `accepted` | Events accepted into this pipeline instance |
| `processed` | Successfully handled events |
| `failed_attempts` | Handler attempts that raised exceptions |
| `dead_lettered` | Events sent to the dead-letter callback |
| `duplicates` | Repeated event IDs rejected by this process-local set |

In production, export these values to your metrics system and alert on sustained queue utilization, long pause duration, rising handler latency, retry spikes and dead-letter growth. Track end-to-end event age as well; queue depth alone does not show how stale the oldest event has become.

## 8. Reliability, delivery semantics and limitations

This is a compact, in-process reference implementation—not a distributed broker and not a durable queue.

- Queue contents are memory-resident and are lost if the process exits unexpectedly.
- The duplicate set is process-local and grows for the life of the process.
- The default dead-letter handler discards the record; provide a durable callback in real deployments.
- Retry is at-least-once handler invocation within the running process. Your handler should be idempotent.
- The sample does not promise exactly-once delivery.
- The sample does not implement SSE or WebSocket transport clients.
- The REST adapter is synchronous; call it from a dedicated thread (`asyncio.to_thread`) if using it inside an asyncio event loop.
- No account credentials, private feed data or real match data are included.

### Production hardening checklist

- [ ] Replace in-memory queue with a durable broker or persistent queue.
- [ ] Persist idempotency keys and processing state.
- [ ] Persist the feed cursor only after durable application of the corresponding batch.
- [ ] Define retryable versus permanent error classes.
- [ ] Store dead-letter payloads durably with error metadata and replay tooling.
- [ ] Set queue, worker and downstream connection limits from load tests.
- [ ] Export queue depth, event age, pause duration, latency and retry metrics.
- [ ] Add graceful shutdown, cancellation handling and recovery procedures.
- [ ] Secure credentials in a secret manager and rotate them as required.
- [ ] Test burst traffic, slow dependencies, process restarts and feed gaps.

## 9. Tests

The tests cover watermark transitions, bounded-pipeline processing, duplicate suppression, retry-then-success, dead-letter handling, invalid configuration and metrics. Run:

```bash
pytest -q
```

## 10. Suggested repository extensions

- Add a Kafka, RabbitMQ, Redis Streams or cloud-queue adapter.
- Add per-sport or per-event-key lanes where ordering requirements demand it.
- Add adaptive worker scaling based on queue age and downstream saturation.
- Add circuit-breaker integration for failing dependencies.
- Add durable checkpoint coordination for REST pull batches.
- Add dashboards and load-test profiles for burst scenarios.

## 11. License

MIT. See [`LICENSE`](LICENSE).

---

<p align="center"><b>Build resilient real-time sports data consumers.</b><br><a href="https://orbistats.com">Explore Orbistats</a></p>
