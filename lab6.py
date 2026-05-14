import asyncio
import httpx
import time
import os
import random
from typing import List, Dict, Optional


# Task 1.1: Concurrency in Python (Availability Monitoring)
async def check_resource(client: httpx.AsyncClient, name: str, url: str) -> str:
    """
    Checks resource availability with an HTTP GET request.

    Args:
        client: The async HTTP client.
        name: The name of the resource.
        url: The URL to check.

    Returns:
        A string indicating the data source.
    """
    print(f"--- Resource {name} check started ---")
    response = await client.get(url)
    print(f"--- Resource {name} checked (Status: {response.status_code}) ---")
    return f"Data from {name}"


# Task 1.2: Async Search Agent with Interruption
async def recursive_search(
    path: str, extension: str, stop_event: asyncio.Event, results: List[str]
) -> None:
    """
    Recursively searches for files with a specific extension, supporting interruption.

    Args:
        path: The directory path to start the search.
        extension: The file extension to look for.
        stop_event: Event to signal search termination.
        results: List to store found file paths.
    """
    print(f"[Search] Scanning started: {path}")
    for root, dirs, files in os.walk(path):
        if stop_event.is_set():
            print("[Search] Stop signal received. Aborting...")
            break
        for file in files:
            if file.endswith(extension):
                results.append(os.path.join(root, file))
        await asyncio.sleep(0)


async def user_control(stop_event: asyncio.Event) -> None:
    """
    Simulates user input to trigger a stop signal.

    Args:
        stop_event: Event to be set when 'stop' is simulated.
    """
    print("[System] Enter 'stop' to stop (simulated in 2 sec)...")
    await asyncio.sleep(2)
    stop_event.set()
    print("[System] 'stop' signal set.")


# Task 2.1: Rate Limiting (Semaphore)
async def limited_request(
    client: httpx.AsyncClient, url: str, semaphore: asyncio.Semaphore
) -> httpx.Response:
    """
    Executes an HTTP request with rate limiting using a semaphore.

    Args:
        client: The async HTTP client.
        url: The URL to request.
        semaphore: The semaphore controlling concurrency.

    Returns:
        The HTTP response.
    """
    async with semaphore:
        return await client.get(url)


# Task 2.2: Safety Lifeline for Event Loop (to_thread)
def heavy_computation(data: str) -> str:
    """
    Simulates a heavy synchronous CPU-bound task.

    Args:
        data: Input data for the task.

    Returns:
        The result of the computation.
    """
    print(f"[Computation] Starting heavy task for {data}...")
    time.sleep(3)
    return f"Result {data}"


async def async_monitor() -> None:
    """
    Asynchronously monitors system activity to prove the event loop is not blocked.
    """
    for _ in range(10):
        print("[System] Running stably, thread not blocked...")
        await asyncio.sleep(0.5)


# Task 3.1: Producer-Consumer (Queue)
async def producer(queue: asyncio.Queue[Optional[str]], count: int) -> None:
    """
    Generates messages and places them into an async queue.

    Args:
        queue: The async queue for messages.
        count: The number of messages to generate.
    """
    for i in range(1, count + 1):
        msg = f"Log message #{i}"
        await queue.put(msg)
        await asyncio.sleep(random.uniform(0.1, 0.3))
    await queue.put(None)
    await queue.put(None)
    print("[Producer] Work finished, markers placed.")


async def consumer(
    name: str, queue: asyncio.Queue[Optional[str]], stats: Dict[str, int]
) -> None:
    """
    Processes messages from the queue.

    Args:
        name: The name of the consumer.
        queue: The async queue to read from.
        stats: Dictionary to track processing statistics.
    """
    while True:
        msg = await queue.get()
        if msg is None:
            queue.task_done()
            print(f"[Consumer {name}] Termination signal received.")
            break
        await asyncio.sleep(0.5)
        stats[name] += 1
        queue.task_done()
        print(f"[Consumer {name}] Processed: {msg}")


async def main() -> None:
    """
    Main entry point for running all tests and demonstrations.
    """
    # --- TEST 1.1 ---
    print("\n=== TEST 1.1: Concurrency ===")
    url = "https://httpbin.org/delay/1"
    async with httpx.AsyncClient() as client:
        start = time.perf_counter()
        await check_resource(client, "S1", url)
        await check_resource(client, "S2", url)
        await check_resource(client, "S3", url)
        print(f"Sequential: {time.perf_counter() - start:.2f}s")

        start = time.perf_counter()
        await asyncio.gather(
            check_resource(client, "S1", url),
            check_resource(client, "S2", url),
            check_resource(client, "S3", url),
        )
        print(f"Concurrent: {time.perf_counter() - start:.2f}s")

    # --- TEST 1.2 ---
    print("\n=== TEST 1.2: Search with Interruption ===")
    stop_evt = asyncio.Event()
    found_files: List[str] = []
    search_task = asyncio.create_task(
        recursive_search(os.path.expanduser("~"), ".log", stop_evt, found_files)
    )
    await user_control(stop_evt)
    await search_task
    print(f"Found: {len(found_files)} files. First 5: {found_files[:5]}")

    # --- TEST 2.1 ---
    print("\n=== TEST 2.1: Semaphore (Limit 3) ===")
    sem = asyncio.Semaphore(3)
    async with httpx.AsyncClient() as client:
        start = time.perf_counter()
        tasks = [limited_request(client, url, sem) for _ in range(10)]
        await asyncio.gather(*tasks)
        print(f"Time with semaphore (limit 3): {time.perf_counter() - start:.2f}s")

    # --- TEST 2.2 ---
    print("\n=== TEST 2.2: to_thread (Non-blocking monitoring) ===")
    monitor_task = asyncio.create_task(async_monitor())
    await asyncio.to_thread(heavy_computation, "Data_Block_1")
    await monitor_task

    # --- TEST 3.1 ---
    print("\n=== TEST 3.1: Producer-Consumer (Queue) ===")
    queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
    stats = {"C1": 0, "C2": 0}
    start = time.perf_counter()
    await asyncio.gather(
        producer(queue, 20), consumer("C1", queue, stats), consumer("C2", queue, stats)
    )
    print(f"Total time: {time.perf_counter() - start:.2f}s")
    print(f"Statistics: {stats}")


if __name__ == "__main__":
    asyncio.run(main())
