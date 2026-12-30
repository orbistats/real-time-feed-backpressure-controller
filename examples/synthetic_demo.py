"""Run: python examples/synthetic_demo.py (all events are synthetic)."""
import asyncio, time
from feed_backpressure import BackpressurePipeline, FeedEvent

async def main():
    async def handle(event):
        await asyncio.sleep(0.04)  # synthetic downstream latency
        print(f"processed {event.event_id}: {event.payload.get('sport')} / {event.payload.get('dataType')}")
    async def dlq(event, error):
        print(f"DLQ {event.event_id}: {error}")
    pipeline = BackpressurePipeline(handle, capacity=8, workers=2, dead_letter=dlq)
    await pipeline.start()
    for i in range(20):
        # SYNTHETIC sample only; not an Orbistats production response.
        await pipeline.submit(FeedEvent(f"SYN-{i:03}", {"sport":"Football", "dataType":"Livescore", "live":True}, time.time()))
    await pipeline.join()
    print("metrics:", pipeline.metrics())
    await pipeline.close()

if __name__ == "__main__": asyncio.run(main())
