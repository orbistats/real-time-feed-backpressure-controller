import asyncio, time
import pytest
from feed_backpressure import BackpressureController, BackpressurePipeline, FeedEvent

@pytest.mark.asyncio
async def test_controller_pauses_at_high_and_resumes_below_low():
    c = BackpressureController(10, high_ratio=.8, low_ratio=.3)
    await c.observe_queue(8)
    assert c.snapshot().paused
    await c.observe_queue(3)
    assert not c.snapshot().paused

@pytest.mark.asyncio
async def test_pipeline_processes_all_events():
    seen=[]
    async def handler(e): seen.append(e.event_id)
    p=BackpressurePipeline(handler, capacity=4, workers=2)
    await p.start()
    for i in range(12): await p.submit(FeedEvent(str(i), {}, time.time()))
    await p.join(); await p.close()
    assert len(seen)==12 and p.stats.processed==12

@pytest.mark.asyncio
async def test_duplicate_event_is_ignored():
    async def handler(e): pass
    p=BackpressurePipeline(handler, capacity=4, workers=1)
    await p.start()
    e=FeedEvent("same", {}, time.time())
    assert await p.submit(e) is True
    assert await p.submit(e) is False
    await p.close()
    assert p.stats.duplicates==1

@pytest.mark.asyncio
async def test_retry_then_success():
    calls=0
    async def handler(e):
        nonlocal calls; calls+=1
        if calls<3: raise RuntimeError("temporary")
    p=BackpressurePipeline(handler, capacity=4, workers=1, retry_base=0)
    await p.start(); await p.submit(FeedEvent("retry", {}, time.time()))
    await p.close()
    assert calls==3 and p.stats.processed==1 and p.stats.failed==2

@pytest.mark.asyncio
async def test_dead_letter_after_retries():
    dead=[]
    async def handler(e): raise RuntimeError("permanent")
    async def dlq(e, err): dead.append(e.event_id)
    p=BackpressurePipeline(handler, capacity=4, workers=1, max_retries=1, retry_base=0, dead_letter=dlq)
    await p.start(); await p.submit(FeedEvent("bad", {}, time.time())); await p.close()
    assert dead==["bad"] and p.stats.dead_lettered==1

def test_invalid_capacity_rejected():
    with pytest.raises(ValueError): BackpressureController(1)

def test_invalid_watermarks_rejected():
    with pytest.raises(ValueError): BackpressureController(10, high_ratio=.2, low_ratio=.3)

def test_metrics_report_capacity():
    async def handler(e): pass
    async def run():
        p=BackpressurePipeline(handler, capacity=5, workers=1); await p.start()
        m=p.metrics(); await p.close(); return m
    m=asyncio.run(run())
    assert m["queue_capacity"]==5 and m["queue_utilization"]==0
