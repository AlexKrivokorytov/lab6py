import asyncio
import pytest
from lab6 import heavy_computation, producer, consumer

@pytest.mark.asyncio
async def test_heavy_computation() -> None:
    """Tests the synchronous heavy computation function."""
    result = heavy_computation("test")
    assert result == "Result test"

@pytest.mark.asyncio
async def test_producer_consumer_logic() -> None:
    """Tests the queue-based producer and consumer interaction."""
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    stats = {"C1": 0}
    
    await producer(queue, 5)
    
    # Run consumer until it finishes (it will see None and stop)
    await consumer("C1", queue, stats)
    
    assert stats["C1"] == 5

@pytest.mark.asyncio
async def test_producer_markers() -> None:
    """Verifies that the producer places two None markers for two consumers."""
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    await producer(queue, 1)
    
    # Queue should contain: "Log message #1", None, None
    assert queue.qsize() == 3
    await queue.get() # message
    assert await queue.get() is None
    assert await queue.get() is None
